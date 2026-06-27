package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	_ "github.com/lib/pq"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

// Structural declarations
type Project struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type Deployment struct {
	ID        string    `json:"id"`
	ProjectID string    `json:"project_id"`
	Version   int       `json:"version"`
	Status    string    `json:"status"`
	ImageTag  string    `json:"image_tag"`
	Logs      string    `json:"logs"`
	CreatedAt time.Time `json:"created_at"`
}

type Secret struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	Key       string `json:"key"`
	Val       string `json:"val"`
}

// In-memory fallback structures
var (
	fallbackProjects    = []Project{}
	fallbackDeployments = []Deployment{}
	fallbackSecrets     = []Secret{}
	fallbackMutex       sync.Mutex
)

// Prometheus Metrics
var (
	deploymentsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cloudforge_deployments_total",
		Help: "Total number of app deployments triggered.",
	})
	deploymentErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cloudforge_deployment_errors_total",
		Help: "Total number of failed app deployments.",
	})
	runningPods = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cloudforge_running_pods",
		Help: "Current count of active simulated pods/containers.",
	})
	cpuUsage = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cloudforge_cpu_usage_percent",
		Help: "Simulated host CPU utilization percent.",
	})
	memoryUsage = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cloudforge_memory_usage_mb",
		Help: "Simulated host Memory utilization in MB.",
	})
)

// Clients & connections
var (
	db             *sql.DB
	redisClient    *redis.Client
	kafkaWriter    *kafka.Writer
	dbOffline      = true
	redisOffline   = true
	kafkaOffline   = true
	upgrader       = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	wsClients      = make(map[string]map[*websocket.Conn]bool) // deploymentId -> sockets
	wsClientsMutex sync.Mutex
)

func init() {
	// Register metrics
	prometheus.MustRegister(deploymentsTotal)
	prometheus.MustRegister(deploymentErrorsTotal)
	prometheus.MustRegister(runningPods)
	prometheus.MustRegister(cpuUsage)
	prometheus.MustRegister(memoryUsage)

	// Populate initial mock projects in fallbacks
	fallbackProjects = append(fallbackProjects, Project{
		ID:        "proj-nodejs-app",
		Name:      "NodeJS Backend API",
		Status:    "running",
		CreatedAt: time.Now().Add(-5 * time.Hour),
	})
	fallbackDeployments = append(fallbackDeployments, Deployment{
		ID:        "deploy-v1-nodejs",
		ProjectID: "proj-nodejs-app",
		Version:   1,
		Status:    "success",
		ImageTag:  "node-api:v1.0",
		Logs:      "[SYSTEM] Container successfully deployed.\\n[RUN] Listening on port 8080\\n",
		CreatedAt: time.Now().Add(-5 * time.Hour),
	})
	fallbackSecrets = append(fallbackSecrets, Secret{
		ID:        "sec-1",
		ProjectID: "proj-nodejs-app",
		Key:       "PORT",
		Val:       "8080",
	})
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8085"
	}

	dbURL := os.Getenv("DATABASE_URL")
	redisURL := os.Getenv("REDIS_URL")
	kafkaURL := os.Getenv("KAFKA_URL")

	// Connect PostgreSQL
	if dbURL != "" {
		var err error
		db, err = sql.Open("postgres", dbURL)
		if err == nil {
			db.SetMaxOpenConns(5)
			db.SetMaxIdleConns(2)
			db.SetConnMaxLifetime(5 * time.Minute)
			err = db.Ping()
			if err == nil {
				log.Println("[DATABASE] Connected to PostgreSQL.")
				dbOffline = false
				bootstrapSchema()
			} else {
				log.Printf("[DATABASE WARNING] postgres ping failed: %v. Falling back to memory.\\n", err)
			}
		} else {
			log.Printf("[DATABASE WARNING] postgres init failed: %v. Falling back to memory.\\n", err)
		}
	}

	// Connect Redis
	if redisURL != "" {
		redisClient = redis.NewClient(&redis.Options{
			Addr:        redisURL,
			DialTimeout: 3 * time.Second,
		})
		_, err := redisClient.Ping(context.Background()).Result()
		if err == nil {
			log.Println("[REDIS] Connected to Redis.")
			redisOffline = false
		} else {
			log.Printf("[REDIS WARNING] Redis ping failed: %v. Falling back to memory.\\n", err)
		}
	}

	// Connect Kafka
	if kafkaURL != "" {
		kafkaWriter = &kafka.Writer{
			Addr:         kafka.TCP(kafkaURL),
			Topic:        "cloudforge_build_logs",
			Balancer:     &kafka.LeastBytes{},
			BatchTimeout: 10 * time.Millisecond,
		}
		// Quick validation connection probe
		conn, err := kafka.Dial("tcp", kafkaURL)
		if err == nil {
			conn.Close()
			log.Println("[KAFKA] Connected to Apache Kafka.")
			kafkaOffline = false
			go startKafkaConsumer(kafkaURL)
		} else {
			log.Printf("[KAFKA WARNING] Kafka connect failed: %v. Falling back to channels.\\n", err)
		}
	}

	// Start simulated metric fluctuations loader in background
	go runMetricSimulator()

	// HTTP Handlers REST APIs
	http.HandleFunc("/api/projects", handleProjects)
	http.HandleFunc("/api/projects/", handleProjectSubroutes)
	http.HandleFunc("/api/deployments/", handleDeploymentSubroutes)
	http.HandleFunc("/ws/logs/", handleWebSocketLogs)

	// Prometheus Metrics endpoint
	http.Handle("/metrics", promhttp.Handler())

	// CORS wrapper middleware
	corsServer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.DefaultServeMux.ServeHTTP(w, r)
	})

	log.Printf("[SYSTEM] CloudForge Orchestrator Backend running on port %s\\n", port)
	if err := http.ListenAndServe(":"+port, corsServer); err != nil {
		log.Fatalf("[FATAL] Server startup failed: %v", err)
	}
}

func bootstrapSchema() {
	schemaQueries := []string{
		`CREATE TABLE IF NOT EXISTS projects (
			id VARCHAR(100) PRIMARY KEY,
			name VARCHAR(255) NOT NULL,
			status VARCHAR(50) NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS deployments (
			id VARCHAR(100) PRIMARY KEY,
			project_id VARCHAR(100) REFERENCES projects(id) ON DELETE CASCADE,
			version INT NOT NULL,
			status VARCHAR(50) NOT NULL,
			image_tag VARCHAR(255) NOT NULL,
			logs TEXT DEFAULT '',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS secrets (
			id VARCHAR(100) PRIMARY KEY,
			project_id VARCHAR(100) REFERENCES projects(id) ON DELETE CASCADE,
			key VARCHAR(255) NOT NULL,
			val TEXT NOT NULL
		);`,
	}

	for _, query := range schemaQueries {
		if _, err := db.Exec(query); err != nil {
			log.Fatalf("[DATABASE ERROR] Failed schema provisioning: %v", err)
		}
	}
}

// REST Handlers implementation
func handleProjects(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet {
		projects := []Project{}
		if dbOffline {
			fallbackMutex.Lock()
			projects = append(projects, fallbackProjects...)
			fallbackMutex.Unlock()
		} else {
			rows, err := db.Query("SELECT id, name, status, created_at FROM projects ORDER BY created_at DESC;")
			if err == nil {
				defer rows.Close()
				for rows.Next() {
					var p Project
					rows.Scan(&p.ID, &p.Name, &p.Status, &p.CreatedAt)
					projects = append(projects, p)
				}
			}
		}
		json.NewEncoder(w).Encode(projects)
		return
	}

	if r.Method == http.MethodPost {
		var req struct {
			Name string `json:"name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		id := "proj-" + strings.ToLower(strings.ReplaceAll(req.Name, " ", "-"))
		p := Project{
			ID:        id,
			Name:      req.Name,
			Status:    "ready",
			CreatedAt: time.Now(),
		}

		if dbOffline {
			fallbackMutex.Lock()
			fallbackProjects = append([]Project{p}, fallbackProjects...)
			fallbackMutex.Unlock()
		} else {
			_, err := db.Exec("INSERT INTO projects (id, name, status, created_at) VALUES ($1, $2, $3, $4);", p.ID, p.Name, p.Status, p.CreatedAt)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		json.NewEncoder(w).Encode(p)
		return
	}
}

func handleProjectSubroutes(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	parts := strings.Split(r.URL.Path, "/")
	// e.g. /api/projects/{id}/deploy or /api/projects/{id}/secrets
	if len(parts) < 5 {
		http.Error(w, "Invalid route parameters", http.StatusBadRequest)
		return
	}
	projectID := parts[3]
	action := parts[4]

	if action == "deploy" && r.Method == http.MethodPost {
		var req struct {
			Template string `json:"template"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		
		deployID := fmt.Sprintf("deploy-v%d-%d", rand.Intn(1000), time.Now().Unix()%1000)
		
		d := Deployment{
			ID:        deployID,
			ProjectID: projectID,
			Version:   1, // will dynamically aggregate on build loop
			Status:    "building",
			ImageTag:  fmt.Sprintf("%s:%s", projectID, deployID[:8]),
			Logs:      "",
			CreatedAt: time.Now(),
		}

		if dbOffline {
			fallbackMutex.Lock()
			// Update project status to deploy
			for i, p := range fallbackProjects {
				if p.ID == projectID {
					fallbackProjects[i].Status = "building"
				}
			}
			// Calculate next version
			vCount := 1
			for _, dep := range fallbackDeployments {
				if dep.ProjectID == projectID {
					vCount++
				}
			}
			d.Version = vCount
			fallbackDeployments = append([]Deployment{d}, fallbackDeployments...)
			fallbackMutex.Unlock()
		} else {
			db.Exec("UPDATE projects SET status = 'building' WHERE id = $1;", projectID)
			var count int
			db.QueryRow("SELECT COUNT(*) FROM deployments WHERE project_id = $1;", projectID).Scan(&count)
			d.Version = count + 1
			db.Exec("INSERT INTO deployments (id, project_id, version, status, image_tag, logs, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7);",
				d.ID, d.ProjectID, d.Version, d.Status, d.ImageTag, d.Logs, d.CreatedAt)
		}

		// Trigger background Docker/K8s build pipeline
		go startDeploymentBuild(d, req.Template)

		json.NewEncoder(w).Encode(d)
		return
	}

	if action == "secrets" {
		if r.Method == http.MethodGet {
			secrets := []Secret{}
			if dbOffline {
				fallbackMutex.Lock()
				for _, s := range fallbackSecrets {
					if s.ProjectID == projectID {
						secrets = append(secrets, s)
					}
				}
				fallbackMutex.Unlock()
			} else {
				rows, err := db.Query("SELECT id, project_id, key, val FROM secrets WHERE project_id = $1;", projectID)
				if err == nil {
					defer rows.Close()
					for rows.Next() {
						var s Secret
						rows.Scan(&s.ID, &s.ProjectID, &s.Key, &s.Val)
						secrets = append(secrets, s)
					}
				}
			}
			json.NewEncoder(w).Encode(secrets)
			return
		}
		if r.Method == http.MethodPost {
			var req struct {
				Key string `json:"key"`
				Val string `json:"val"`
			}
			json.NewDecoder(r.Body).Decode(&req)
			s := Secret{
				ID:        fmt.Sprintf("sec-%d", rand.Intn(10000)),
				ProjectID: projectID,
				Key:       req.Key,
				Val:       req.Val,
			}

			if dbOffline {
				fallbackMutex.Lock()
				fallbackSecrets = append(fallbackSecrets, s)
				fallbackMutex.Unlock()
			} else {
				db.Exec("INSERT INTO secrets (id, project_id, key, val) VALUES ($1, $2, $3, $4);", s.ID, s.ProjectID, s.Key, s.Val)
			}
			json.NewEncoder(w).Encode(s)
			return
		}
	}

	if action == "deployments" && r.Method == http.MethodGet {
		deployments := []Deployment{}
		if dbOffline {
			fallbackMutex.Lock()
			for _, d := range fallbackDeployments {
				if d.ProjectID == projectID {
					deployments = append(deployments, d)
				}
			}
			fallbackMutex.Unlock()
		} else {
			rows, err := db.Query("SELECT id, project_id, version, status, image_tag, logs, created_at FROM deployments WHERE project_id = $1 ORDER BY created_at DESC;", projectID)
			if err == nil {
				defer rows.Close()
				for rows.Next() {
					var d Deployment
					rows.Scan(&d.ID, &d.ProjectID, &d.Version, &d.Status, &d.ImageTag, &d.Logs, &d.CreatedAt)
					deployments = append(deployments, d)
				}
			}
		}
		json.NewEncoder(w).Encode(deployments)
		return
	}
}

func handleDeploymentSubroutes(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	parts := strings.Split(r.URL.Path, "/")
	// e.g. /api/deployments/{id}/rollback
	if len(parts) < 5 {
		http.Error(w, "Invalid route parameter mapping", http.StatusBadRequest)
		return
	}
	deployID := parts[3]
	action := parts[4]

	if action == "rollback" && r.Method == http.MethodPost {
		var target Deployment
		found := false

		if dbOffline {
			fallbackMutex.Lock()
			for _, dep := range fallbackDeployments {
				if dep.ID == deployID {
					target = dep
					found = true
				}
			}
			if found {
				// Create new deployment representing rollback
				rollbackID := fmt.Sprintf("deploy-rollback-%d", time.Now().Unix()%1000)
				vCount := 1
				for _, dep := range fallbackDeployments {
					if dep.ProjectID == target.ProjectID {
						vCount++
					}
				}
				rb := Deployment{
					ID:        rollbackID,
					ProjectID: target.ProjectID,
					Version:   vCount,
					Status:    "running",
					ImageTag:  target.ImageTag,
					Logs:      fmt.Sprintf("[ROLLBACK] Reverted deployment target successfully to version v%d (%s)\\n", target.Version, target.ID[:8]),
					CreatedAt: time.Now(),
				}
				fallbackDeployments = append([]Deployment{rb}, fallbackDeployments...)
				// Update project status to running
				for i, p := range fallbackProjects {
					if p.ID == target.ProjectID {
						fallbackProjects[i].Status = "running"
					}
				}
				fallbackMutex.Unlock()
				json.NewEncoder(w).Encode(rb)
				return
			}
			fallbackMutex.Unlock()
		} else {
			err := db.QueryRow("SELECT id, project_id, version, status, image_tag, logs, created_at FROM deployments WHERE id = $1;", deployID).
				Scan(&target.ID, &target.ProjectID, &target.Version, &target.Status, &target.ImageTag, &target.Logs, &target.CreatedAt)
			if err == nil {
				found = true
				rollbackID := fmt.Sprintf("deploy-rollback-%d", time.Now().Unix()%1000)
				var count int
				db.QueryRow("SELECT COUNT(*) FROM deployments WHERE project_id = $1;", target.ProjectID).Scan(&count)
				rb := Deployment{
					ID:        rollbackID,
					ProjectID: target.ProjectID,
					Version:   count + 1,
					Status:    "running",
					ImageTag:  target.ImageTag,
					Logs:      fmt.Sprintf("[ROLLBACK] Reverted deployment target successfully to version v%d (%s)\\n", target.Version, target.ID[:8]),
					CreatedAt: time.Now(),
				}
				db.Exec("INSERT INTO deployments (id, project_id, version, status, image_tag, logs, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7);",
					rb.ID, rb.ProjectID, rb.Version, rb.Status, rb.ImageTag, rb.Logs, rb.CreatedAt)
				db.Exec("UPDATE projects SET status = 'running' WHERE id = $1;", target.ProjectID)
				json.NewEncoder(w).Encode(rb)
				return
			}
		}

		if !found {
			http.Error(w, "Deployment not found", http.StatusNotFound)
		}
	}
}

// Background Build & Deploy simulator
func startDeploymentBuild(d Deployment, template string) {
	log.Printf("[BUILD ENGINE] Initiating docker compile pipeline for image: %s\\n", d.ImageTag)
	deploymentsTotal.Inc()

	steps := []string{
		fmt.Sprintf("[INFO] Loading context template framework: %s", template),
		"[BUILD] Step 1/5 - Resolving project dependencies...",
		"[BUILD] Step 2/5 - Injecting environmental secrets...",
		"[BUILD] Step 3/5 - Triggering multi-stage Docker compilation...",
		"[BUILD] Step 4/5 - Image successfully compiled. Pushing to registry...",
		"[DEPLOY] Step 5/5 - Initializing simulated Kubernetes cluster scheduler...",
		fmt.Sprintf("[RUN] Deploying replica pods on namespace '%s'...", d.ProjectID),
		"[RUN] Pod successfully mounted. Pod ID: pod-" + d.ID[7:12] + ". Port mapping: :8080->:80",
		"[RUN] Health check status: SUCCESS (http://localhost:8080/health)",
		"[SYSTEM] Core pipeline completed successfully.",
	}

	accumulatedLogs := ""
	for i, step := range steps {
		time.Sleep(1 * time.Second) // simulate compilation duration
		logText := fmt.Sprintf("[%s] %s\\n", time.Now().Format("15:04:05"), step)
		accumulatedLogs += logText
		
		// Send log to Kafka log topic
		pushLogToKafka(d.ID, logText)
		
		// Emit WS real-time log chunk
		emitWSLog(d.ID, logText)
		
		// Set fail state simulate
		if i == 3 && strings.Contains(strings.ToLower(d.ProjectID), "fail") {
			failureLog := "[FATAL ERROR] Docker compilation crashed. Exit code: 1"
			pushLogToKafka(d.ID, failureLog)
			emitWSLog(d.ID, failureLog)
			updateDeploymentStatus(d.ProjectID, d.ID, "failed", accumulatedLogs+failureLog)
			deploymentErrorsTotal.Inc()
			return
		}
	}

	// Update DB to success running
	updateDeploymentStatus(d.ProjectID, d.ID, "success", accumulatedLogs)
	runningPods.Inc()
}

func pushLogToKafka(deployID, logText) {
	if kafkaOffline {
		return
	}
	payload := map[string]string{
		"deploy_id": deployID,
		"log":       logText,
	}
	body, _ := json.Marshal(payload)
	
	err := kafkaWriter.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(deployID),
		Value: body,
	})
	if err != nil {
		log.Printf("[KAFKA ERROR] Failed to push logs: %v", err)
	}
}

func updateDeploymentStatus(projectID, deployID, status, logs string) {
	if dbOffline {
		fallbackMutex.Lock()
		for i, dep := range fallbackDeployments {
			if dep.ID == deployID {
				fallbackDeployments[i].Status = status
				fallbackDeployments[i].Logs = logs
			}
		}
		for i, p := range fallbackProjects {
			if p.ID == projectID {
				if status == "success" {
					fallbackProjects[i].Status = "running"
				} else {
					fallbackProjects[i].Status = "failed"
				}
			}
		}
		fallbackMutex.Unlock()
	} else {
		db.Exec("UPDATE deployments SET status = $1, logs = $2 WHERE id = $3;", status, logs, deployID)
		pStatus := "running"
		if status == "failed" {
			pStatus = "failed"
		}
		db.Exec("UPDATE projects SET status = $1 WHERE id = $2;", pStatus, projectID)
	}
}

// Websocket Upgrader Handler
func handleWebSocketLogs(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) < 4 {
		http.Error(w, "Invalid path parameters", http.StatusBadRequest)
		return
	}
	deployID := parts[3]

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[WEBSOCKET ERROR] Upgrade fail: %v", err)
		return
	}

	wsClientsMutex.Lock()
	if _, ok := wsClients[deployID]; !ok {
		wsClients[deployID] = make(map[*websocket.Conn]bool)
	}
	wsClients[deployID][conn] = true
	wsClientsMutex.Unlock()

	conn.WriteMessage(websocket.TextMessage, []byte("[SYSTEM] Connection attached to real-time orchestrator stream.\\n"))

	// Keep alive/Read loop
	go func() {
		defer func() {
			wsClientsMutex.Lock()
			delete(wsClients[deployID], conn)
			if len(wsClients[deployID]) == 0 {
				delete(wsClients, deployID)
			}
			wsClientsMutex.Unlock()
			conn.Close()
		}()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				break
			}
		}
	}()
}

func emitWSLog(deployID, logText string) {
	wsClientsMutex.Lock()
	defer wsClientsMutex.Unlock()
	
	clients, ok := wsClients[deployID]
	if !ok {
		return
	}
	for conn := range clients {
		conn.WriteMessage(websocket.TextMessage, []byte(logText))
	}
}

func startKafkaConsumer(kafkaURL string) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaURL},
		Topic:    "cloudforge_build_logs",
		GroupID:  "cloudforge_metrics_consumer",
		MinBytes: 10,
		MaxBytes: 10e6,
	})
	defer r.Close()

	log.Println("[KAFKA] Log telemetries consumer worker started.")
	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			break
		}
		// Consumer just parses output to print backend telemetry loops metrics
		var payload map[string]string
		if err := json.Unmarshal(m.Value, &payload); err == nil {
			log.Printf("[KAFKA TELEMETRY] Log parsed for %s: %s", payload["deploy_id"], strings.TrimSpace(payload["log"]))
		}
	}
}

func runMetricSimulator() {
	for {
		// Randomly swing system parameters representing loads
		cpu := 15.0 + rand.Float64()*45.0
		mem := 512.0 + rand.Float64()*1024.0
		
		cpuUsage.Set(cpu)
		memoryUsage.Set(mem)
		
		time.Sleep(4 * time.Second)
	}
}
