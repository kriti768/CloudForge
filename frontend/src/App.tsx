import React, { useState, useEffect, useRef } from 'react';
import { 
  Layers, 
  Play, 
  Plus, 
  RefreshCw, 
  TrendingUp, 
  Server, 
  AlertCircle
} from 'lucide-react';
import { 
  AreaChart, 
  Area, 
  XAxis, 
  YAxis, 
  Tooltip, 
  ResponsiveContainer 
} from 'recharts';

const API_BASE = 'http://localhost:8085/api';
const WS_BASE = 'ws://localhost:8085/ws';

interface Project {
  id: string;
  name: string;
  status: string;
  created_at: string;
}

interface Deployment {
  id: string;
  project_id: string;
  version: number;
  status: string;
  image_tag: string;
  logs: string;
  created_at: string;
}

interface Secret {
  id: string;
  project_id: string;
  key: string;
  val: string;
}

export default function App() {
  const [projects, setProjects] = useState<Project[]>([]);
  const [selectedProjectId, setSelectedProjectId] = useState<string>('');
  
  const [deployments, setDeployments] = useState<Deployment[]>([]);
  const [selectedDeployment, setSelectedDeployment] = useState<Deployment | null>(null);
  
  const [secrets, setSecrets] = useState<Secret[]>([]);
  const [newSecretKey, setNewSecretKey] = useState<string>('');
  const [newSecretVal, setNewSecretVal] = useState<string>('');
  
  const [newProjectName, setNewProjectName] = useState<string>('');
  const [showCreateForm, setShowCreateForm] = useState<boolean>(false);
  const [deployTemplate, setDeployTemplate] = useState<string>('NodeJS Web App');

  const [activeTab, setActiveTab] = useState<'pipeline' | 'history' | 'secrets' | 'metrics'>('pipeline');
  const [activeLogStream, setActiveLogStream] = useState<string>('');
  const [isRunning, setIsRunning] = useState<boolean>(false);
  const [backendStatus, setBackendStatus] = useState<'online' | 'offline'>('online');
  const [websocketActive, setWebsocketActive] = useState<boolean>(false);

  // Autoscaling configurations
  const [minReplicas, setMinReplicas] = useState<number>(2);
  const [maxReplicas, setMaxReplicas] = useState<number>(5);

  // Chart Metric Data
  const [cpuHistory, setCpuHistory] = useState<{ time: string; val: number }[]>([]);
  const [memHistory, setMemHistory] = useState<{ time: string; val: number }[]>([]);

  const terminalEndRef = useRef<HTMLDivElement>(null);
  const wsRef = useRef<WebSocket | null>(null);

  // Auto scroll terminal logs
  useEffect(() => {
    if (terminalEndRef.current) {
      terminalEndRef.current.scrollIntoView({ behavior: 'smooth' });
    }
  }, [activeLogStream]);

  // Load backend stats
  const fetchData = async () => {
    try {
      const projRes = await fetch(`${API_BASE}/projects`);
      if (projRes.ok) {
        const projData = await projRes.json();
        setProjects(projData);
        if (projData.length > 0 && !selectedProjectId) {
          setSelectedProjectId(projData[0].id);
        }
      }
      setBackendStatus('online');
    } catch (err) {
      setBackendStatus('offline');
      // Load fallback mock projects
      if (projects.length === 0) {
        setProjects([
          {
            id: 'proj-nodejs-app',
            name: 'NodeJS Backend API',
            status: 'running',
            created_at: new Date().toISOString()
          },
          {
            id: 'proj-python-service',
            name: 'Python Microservice',
            status: 'ready',
            created_at: new Date().toISOString()
          }
        ]);
        setSelectedProjectId('proj-nodejs-app');
      }
    }
  };

  // Load project-specific sub-details
  const fetchSubDetails = async () => {
    if (!selectedProjectId) return;
    
    if (backendStatus === 'offline') {
      // Mocked deployments
      setDeployments([
        {
          id: 'deploy-v1-nodejs',
          project_id: selectedProjectId,
          version: 1,
          status: 'success',
          image_tag: `${selectedProjectId}:v1.0`,
          logs: '[SYSTEM] Container successfully deployed.\n[RUN] Listening on port 8080\n[RUN] Database pool initialized.\n',
          created_at: new Date().toISOString()
        }
      ]);
      setSecrets([
        { id: 'sec-1', project_id: selectedProjectId, key: 'PORT', val: '8080' },
        { id: 'sec-2', project_id: selectedProjectId, key: 'DB_HOST', val: 'postgres-db' }
      ]);
      return;
    }

    try {
      const depRes = await fetch(`${API_BASE}/projects/${selectedProjectId}/deployments`);
      if (depRes.ok) {
        const depData = await depRes.json();
        setDeployments(depData);
        // Auto-select latest deployment log if none selected
        if (depData.length > 0 && !selectedDeployment) {
          setSelectedDeployment(depData[0]);
        }
      }

      const secRes = await fetch(`${API_BASE}/projects/${selectedProjectId}/secrets`);
      if (secRes.ok) {
        setSecrets(await secRes.json());
      }
    } catch (err) {
      console.error('Failed to load project details:', err);
    }
  };

  useEffect(() => {
    fetchData();
    const interval = setInterval(fetchData, 8000);
    return () => clearInterval(interval);
  }, []);

  useEffect(() => {
    fetchSubDetails();
  }, [selectedProjectId, backendStatus]);

  // Chart metrics simulator
  useEffect(() => {
    const chartInterval = setInterval(() => {
      const now = new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
      
      // Simulate fluctuation depending on deploy state
      let cpuVal = 10 + Math.random() * 20;
      let memVal = 420 + Math.random() * 80;

      if (isRunning) {
        cpuVal = 65 + Math.random() * 25; // Spikes during Docker compilation!
        memVal = 820 + Math.random() * 120;
      }

      setCpuHistory(prev => [...prev.slice(-15), { time: now, val: Math.round(cpuVal) }]);
      setMemHistory(prev => [...prev.slice(-15), { time: now, val: Math.round(memVal) }]);
    }, 2000);

    return () => clearInterval(chartInterval);
  }, [isRunning]);

  // Handle Project Creation
  const handleCreateProject = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newProjectName) return;

    if (backendStatus === 'offline') {
      const p: Project = {
        id: 'proj-' + newProjectName.toLowerCase().replace(/ /g, '-'),
        name: newProjectName,
        status: 'ready',
        created_at: new Date().toISOString()
      };
      setProjects(prev => [p, ...prev]);
      setSelectedProjectId(p.id);
      setNewProjectName('');
      setShowCreateForm(false);
      return;
    }

    try {
      const res = await fetch(`${API_BASE}/projects`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name: newProjectName }),
      });
      if (res.ok) {
        const p = await res.json();
        setProjects(prev => [p, ...prev]);
        setSelectedProjectId(p.id);
        setNewProjectName('');
        setShowCreateForm(false);
      }
    } catch (err) {
      console.error(err);
    }
  };

  // Trigger Deployment Build
  const handleDeploy = async () => {
    if (!selectedProjectId || isRunning) return;

    setIsRunning(true);
    setActiveLogStream('[SYSTEM] Publishing deployment job context...\n');
    setSelectedDeployment(null);
    setWebsocketActive(false);

    if (backendStatus === 'offline') {
      simulateLocalDeploy();
      return;
    }

    try {
      const res = await fetch(`${API_BASE}/projects/${selectedProjectId}/deploy`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ template: deployTemplate })
      });

      if (res.ok) {
        const dep = await res.json();
        connectWebSocketLogs(dep.id);
      }
    } catch (err: any) {
      setActiveLogStream(prev => prev + `[ERROR] Failed to compile: ${err.message}. Running local simulator fallback...\n`);
      simulateLocalDeploy();
    }
  };

  // Connect websocket logs
  const connectWebSocketLogs = (deployId: string) => {
    if (wsRef.current) wsRef.current.close();

    const ws = new WebSocket(`${WS_BASE}/logs/${deployId}`);
    wsRef.current = ws;

    ws.onopen = () => {
      setWebsocketActive(true);
      setActiveLogStream(prev => prev + `[WEBSOCKET] Connected to Docker log broker topic.\n`);
    };

    ws.onmessage = (event) => {
      // Append logs stream
      setActiveLogStream(prev => prev + event.data);
    };

    ws.onclose = () => {
      setWebsocketActive(false);
      setIsRunning(false);
      fetchSubDetails(); // reload deployments
    };
  };

  // Local deploy simulation
  const simulateLocalDeploy = () => {
    let step = 0;
    const steps = [
      `[BUILD] Step 1/5 - Resolving project dependencies (Mock: ${deployTemplate})`,
      '[BUILD] Step 2/5 - Compiling isolated Docker multi-stage images...',
      '[BUILD] Step 3/5 - Tagging container: cloudforge-pod-' + selectedProjectId + ':v2.0',
      '[DEPLOY] Step 4/5 - Deploying target replica pods to local K8s simulator...',
      '[RUN] Step 5/5 - Pod ready. Port mapping :3000->:80. Healthcheck: SUCCESS',
      '[SYSTEM] Deployment successfully compiled.'
    ];

    const timer = setInterval(() => {
      if (step < steps.length) {
        setActiveLogStream(prev => prev + `[${new Date().toLocaleTimeString()}] ${steps[step]}\n`);
        step++;
      } else {
        clearInterval(timer);
        setIsRunning(false);

        const newMockDep: Deployment = {
          id: `deploy-v2-${Date.now()}`,
          project_id: selectedProjectId,
          version: deployments.length + 1,
          status: 'success',
          image_tag: `${selectedProjectId}:v2.0`,
          logs: activeLogStream + '[SYSTEM] Running successfully on local engine.\n',
          created_at: new Date().toISOString()
        };

        setDeployments(prev => [newMockDep, ...prev]);
        setSelectedDeployment(newMockDep);
        
        // Update mock project status
        setProjects(prev => prev.map(p => p.id === selectedProjectId ? { ...p, status: 'running' } : p));
      }
    }, 1200);
  };

  // Add Secret Key Variable
  const handleAddSecret = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newSecretKey || !newSecretVal) return;

    if (backendStatus === 'offline') {
      const newSec: Secret = {
        id: `sec-${Date.now()}`,
        project_id: selectedProjectId,
        key: newSecretKey.toUpperCase(),
        val: newSecretVal
      };
      setSecrets(prev => [...prev, newSec]);
      setNewSecretKey('');
      setNewSecretVal('');
      return;
    }

    try {
      const res = await fetch(`${API_BASE}/projects/${selectedProjectId}/secrets`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ key: newSecretKey.toUpperCase(), val: newSecretVal })
      });
      if (res.ok) {
        const sec = await res.json();
        setSecrets(prev => [...prev, sec]);
        setNewSecretKey('');
        setNewSecretVal('');
      }
    } catch (err) {
      console.error(err);
    }
  };

  // One-Click Rollback Handler
  const handleRollback = async (deployId: string) => {
    if (backendStatus === 'offline') {
      setActiveLogStream(`[SYSTEM] Initiating rollback to deploy tag: ${deployId}...\n[SYSTEM] Stopping current pod instances...\n[SYSTEM] Deploying replica pods pointing to previous image...\n[SUCCESS] Reverted deployment successfully.`);
      setActiveTab('pipeline');
      return;
    }

    try {
      const res = await fetch(`${API_BASE}/deployments/${deployId}/rollback`, {
        method: 'POST'
      });
      if (res.ok) {
        const rbDep = await res.json();
        setActiveTab('pipeline');
        connectWebSocketLogs(rbDep.id);
      }
    } catch (err) {
      console.error(err);
    }
  };

  const selectedProject = projects.find(p => p.id === selectedProjectId);

  const getStatusBadge = (status: string) => {
    switch (status.toLowerCase()) {
      case 'running':
        return <span className="status-pill running">● Running</span>;
      case 'building':
        return <span className="status-pill building">● Building</span>;
      case 'failed':
        return <span className="status-pill failed">● Failed</span>;
      default:
        return <span className="status-pill ready">● Ready</span>;
    }
  };

  return (
    <div className="forge-app">
      
      {/* Brand Header */}
      <header className="forge-header">
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.75rem' }}>
          <Server size={28} style={{ color: 'var(--primary)' }} />
          <h1 className="brand-title">CloudForge Console</h1>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '0.75rem' }}>
          <div className={`status-pill ${backendStatus === 'online' ? 'running' : 'failed'}`}>
            <span>Orchestrator: {backendStatus.toUpperCase()}</span>
          </div>
          {backendStatus === 'offline' && (
            <div style={{ display: 'flex', alignItems: 'center', gap: '4px', fontSize: '0.7rem', color: '#f87171' }}>
              <AlertCircle size={14} />
              <span>Using Local Simulator</span>
            </div>
          )}
        </div>
      </header>

      {/* Main Grid panels */}
      <div className="forge-grid">
        
        {/* Left Sidebar: Projects registry */}
        <aside className="forge-panel">
          <div className="panel-header">
            <span className="panel-title">
              <Layers size={16} />
              Projects
            </span>
            <button 
              id="btn-add-project"
              onClick={() => setShowCreateForm(!showCreateForm)}
              className="btn-secondary"
              style={{ padding: '0.2rem 0.4rem' }}
            >
              <Plus size={14} />
            </button>
          </div>

          {showCreateForm && (
            <form onSubmit={handleCreateProject} style={{ marginBottom: '1rem', background: 'rgba(0,0,0,0.2)', padding: '0.75rem', borderRadius: '10px', display: 'flex', flexDirection: 'column', gap: '0.5rem' }}>
              <input 
                type="text"
                placeholder="Project name..."
                value={newProjectName}
                onChange={(e) => setNewProjectName(e.target.value)}
                className="input-control"
                style={{ fontSize: '0.75rem', padding: '0.5rem' }}
                required
              />
              <div style={{ display: 'flex', gap: '0.25rem', justifyContent: 'flex-end' }}>
                <button type="button" onClick={() => setShowCreateForm(false)} className="btn-secondary" style={{ padding: '0.2rem 0.5rem', fontSize: '0.7rem' }}>Cancel</button>
                <button type="submit" className="btn-primary" style={{ padding: '0.2rem 0.5rem', fontSize: '0.7rem' }}>Create</button>
              </div>
            </form>
          )}

          <div className="sidebar-list">
            {projects.map(p => (
              <div 
                key={p.id}
                onClick={() => setSelectedProjectId(p.id)}
                className={`sidebar-item ${selectedProjectId === p.id ? 'active' : ''}`}
              >
                <span style={{ fontSize: '0.85rem', fontWeight: 600 }}>{p.name}</span>
                {getStatusBadge(p.status)}
              </div>
            ))}
          </div>
        </aside>

        {/* Right Content Area */}
        <main className="forge-panel" style={{ minHeight: '600px' }}>
          {selectedProject ? (
            <>
              {/* Tab Navigation */}
              <div className="tabs-nav">
                <button 
                  className={`tab-btn ${activeTab === 'pipeline' ? 'active' : ''}`}
                  onClick={() => setActiveTab('pipeline')}
                >
                  Deployment Logs
                </button>
                <button 
                  className={`tab-btn ${activeTab === 'history' ? 'active' : ''}`}
                  onClick={() => setActiveTab('history')}
                >
                  Version History
                </button>
                <button 
                  className={`tab-btn ${activeTab === 'secrets' ? 'active' : ''}`}
                  onClick={() => setActiveTab('secrets')}
                >
                  Secrets (ENV)
                </button>
                <button 
                  className={`tab-btn ${activeTab === 'metrics' ? 'active' : ''}`}
                  onClick={() => setActiveTab('metrics')}
                >
                  Observability (Prometheus)
                </button>
              </div>

              {/* TAB 1: PIPELINE & LOGS */}
              {activeTab === 'pipeline' && (
                <div style={{ display: 'flex', flexDirection: 'column', gap: '1rem', flex: 1 }}>
                  
                  {/* Setup & Run Panel */}
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '1rem', background: 'rgba(255,255,255,0.01)', padding: '1rem', borderRadius: '12px', border: '1px solid var(--border)' }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
                      <label className="form-label" style={{ margin: 0 }}>Template Framework:</label>
                      <select 
                        value={deployTemplate} 
                        onChange={(e) => setDeployTemplate(e.target.value)}
                        className="input-control" 
                        style={{ width: '180px', padding: '0.4rem 0.75rem', fontSize: '0.8rem' }}
                      >
                        <option value="NodeJS Web App">NodeJS Web App</option>
                        <option value="Python Microservice">Python Microservice</option>
                        <option value="Static HTML Landing Page">Static HTML Landing Page</option>
                      </select>
                    </div>

                    <button 
                      id="btn-deploy-pipeline"
                      disabled={isRunning}
                      onClick={handleDeploy}
                      className="btn-primary"
                    >
                      {isRunning ? (
                        <>
                          <RefreshCw className="animate-spin" size={16} />
                          <span>Compiling Docker...</span>
                        </>
                      ) : (
                        <>
                          <Play size={16} fill="currentColor" />
                          <span>Trigger Docker Build</span>
                        </>
                      )}
                    </button>
                  </div>

                  {/* K8s Pipeline Steps */}
                  <div className="pipeline-flow">
                    <div className="pipeline-connector"></div>
                    <div className={`pipeline-step ${isRunning ? 'active' : 'completed'}`}>
                      <div className="pipeline-circle">1</div>
                      <span className="pipeline-label">Code Pull</span>
                    </div>
                    <div className={`pipeline-step ${isRunning ? 'active' : ''}`}>
                      <div className="pipeline-circle">2</div>
                      <span className="pipeline-label">Docker Build</span>
                    </div>
                    <div className={`pipeline-step ${isRunning ? 'active' : ''}`}>
                      <div className="pipeline-circle">3</div>
                      <span className="pipeline-label">Registry Push</span>
                    </div>
                    <div className={`pipeline-step ${!isRunning && deployments.length > 0 ? 'completed' : ''}`}>
                      <div className="pipeline-circle">4</div>
                      <span className="pipeline-label">K8s Pod Mount</span>
                    </div>
                  </div>

                  {/* Console logs */}
                  <div className="logs-console">
                    <div className="console-header">
                      <span>deployment_pipeline_logs</span>
                      {websocketActive && <span style={{ color: 'var(--accent)', fontWeight: 'bold' }}>● STREAMING KAFKA</span>}
                    </div>
                    <div className="console-output">
                      {activeLogStream || selectedDeployment?.logs || '[IDLE] Standing by. Trigger a new Docker build above to monitor live log compiles...'}
                      <div ref={terminalEndRef} />
                    </div>
                  </div>

                </div>
              )}

              {/* TAB 2: DEPLOYMENT HISTORY WITH ROLLBACKS */}
              {activeTab === 'history' && (
                <div className="deployments-container">
                  {deployments.length === 0 ? (
                    <div style={{ color: 'var(--text-dark)', textAlign: 'center', padding: '3rem' }}>
                      No deployment history tags recorded yet.
                    </div>
                  ) : (
                    deployments.map((dep) => (
                      <div key={dep.id} className="deployment-card">
                        <div className="deployment-meta">
                          <h4>
                            <span>Version v{dep.version}</span>
                            <span style={{ fontSize: '0.7rem', color: 'var(--accent)', fontFamily: 'var(--font-mono)' }}>({dep.id.substring(0, 8)})</span>
                          </h4>
                          <p>Tag: {dep.image_tag} | Built: {new Date(dep.created_at).toLocaleString()}</p>
                        </div>
                        <div style={{ display: 'flex', alignItems: 'center', gap: '1rem' }}>
                          <span className={`status-pill ${dep.status.toLowerCase()}`}>
                            {dep.status}
                          </span>
                          <button 
                            onClick={() => handleRollback(dep.id)}
                            className="btn-secondary"
                            style={{ fontSize: '0.7rem', padding: '0.4rem 0.75rem' }}
                          >
                            One-Click Rollback
                          </button>
                        </div>
                      </div>
                    ))
                  )}
                </div>
              )}

              {/* TAB 3: SECRETS MANAGEMENT */}
              {activeTab === 'secrets' && (
                <div style={{ display: 'flex', flexDirection: 'column', gap: '1.5rem' }}>
                  <div>
                    <h3 style={{ fontSize: '0.95rem', fontWeight: 600, color: 'white' }}>Secrets & Environment Variables</h3>
                    <p style={{ fontSize: '0.75rem', color: 'var(--text-muted)' }}>Configure environment key-value configurations injected securely into running pods.</p>
                  </div>

                  <form onSubmit={handleAddSecret} style={{ display: 'flex', gap: '0.75rem', background: 'rgba(255,255,255,0.01)', padding: '1rem', borderRadius: '12px', border: '1px solid var(--border)' }}>
                    <input 
                      type="text" 
                      placeholder="KEY (e.g. MONGO_URI)" 
                      value={newSecretKey}
                      onChange={(e) => setNewSecretKey(e.target.value)}
                      className="input-control"
                      style={{ fontSize: '0.75rem' }}
                      required
                    />
                    <input 
                      type="text" 
                      placeholder="Value" 
                      value={newSecretVal}
                      onChange={(e) => setNewSecretVal(e.target.value)}
                      className="input-control"
                      style={{ fontSize: '0.75rem' }}
                      required
                    />
                    <button type="submit" className="btn-primary" style={{ padding: '0.6rem 1.25rem', whiteSpace: 'nowrap' }}>
                      Add Secret
                    </button>
                  </form>

                  <div className="secrets-list">
                    {secrets.length === 0 ? (
                      <div style={{ color: 'var(--text-dark)', fontSize: '0.75rem', textAlign: 'center', padding: '1rem' }}>
                        No secrets declared yet.
                      </div>
                    ) : (
                      secrets.map(s => (
                        <div key={s.id} className="secret-row">
                          <span style={{ fontFamily: 'var(--font-mono)', fontSize: '0.8rem', color: 'var(--primary)', width: '180px', fontWeight: 600 }}>{s.key}</span>
                          <span style={{ fontFamily: 'var(--font-mono)', fontSize: '0.8rem', color: 'var(--text-muted)' }}>•••••••••••• (Encrypted)</span>
                        </div>
                      ))
                    )}
                  </div>
                </div>
              )}

              {/* TAB 4: METRICS OBSERVABILITY */}
              {activeTab === 'metrics' && (
                <div style={{ display: 'flex', flexDirection: 'column', gap: '1.5rem' }}>
                  
                  {/* Autoscaler slider configuration */}
                  <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '1.5rem', background: 'rgba(255,255,255,0.01)', padding: '1.25rem', borderRadius: '12px', border: '1px solid var(--border)' }}>
                    <div style={{ display: 'flex', flexDirection: 'column', gap: '0.5rem' }}>
                      <label className="form-label">Horizontal Autoscaler Min Replicas: {minReplicas}</label>
                      <input 
                        type="range" 
                        min="1" 
                        max="5" 
                        value={minReplicas}
                        onChange={(e) => setMinReplicas(Number(e.target.value))}
                        style={{ cursor: 'pointer' }}
                      />
                    </div>
                    <div style={{ display: 'flex', flexDirection: 'column', gap: '0.5rem' }}>
                      <label className="form-label">Horizontal Autoscaler Max Replicas: {maxReplicas}</label>
                      <input 
                        type="range" 
                        min="5" 
                        max="20" 
                        value={maxReplicas}
                        onChange={(e) => setMaxReplicas(Number(e.target.value))}
                        style={{ cursor: 'pointer' }}
                      />
                    </div>
                  </div>

                  <div className="chart-grid">
                    
                    {/* CPU Utilization Area Chart */}
                    <div className="chart-card">
                      <div className="chart-title">CPU Utilization (Prometheus scraped)</div>
                      <div style={{ width: '100%', height: 200 }}>
                        <ResponsiveContainer>
                          <AreaChart data={cpuHistory}>
                            <defs>
                              <linearGradient id="colorCpu" x1="0" y1="0" x2="0" y2="1">
                                <stop offset="5%" stopColor="#818cf8" stopOpacity={0.4}/>
                                <stop offset="95%" stopColor="#818cf8" stopOpacity={0}/>
                              </linearGradient>
                            </defs>
                            <XAxis dataKey="time" stroke="#475569" fontSize={10} />
                            <YAxis domain={[0, 100]} stroke="#475569" fontSize={10} />
                            <Tooltip contentStyle={{ background: '#0f172a', borderColor: '#334155', color: '#fff' }} />
                            <Area type="monotone" dataKey="val" stroke="#818cf8" strokeWidth={2} fillOpacity={1} fill="url(#colorCpu)" />
                          </AreaChart>
                        </ResponsiveContainer>
                      </div>
                    </div>

                    {/* RAM Memory Area Chart */}
                    <div className="chart-card">
                      <div className="chart-title">Memory Allocation (RSS Resident Set)</div>
                      <div style={{ width: '100%', height: 200 }}>
                        <ResponsiveContainer>
                          <AreaChart data={memHistory}>
                            <defs>
                              <linearGradient id="colorMem" x1="0" y1="0" x2="0" y2="1">
                                <stop offset="5%" stopColor="#06b6d4" stopOpacity={0.4}/>
                                <stop offset="95%" stopColor="#06b6d4" stopOpacity={0}/>
                              </linearGradient>
                            </defs>
                            <XAxis dataKey="time" stroke="#475569" fontSize={10} />
                            <YAxis domain={[300, 1200]} stroke="#475569" fontSize={10} />
                            <Tooltip contentStyle={{ background: '#0f172a', borderColor: '#334155', color: '#fff' }} />
                            <Area type="monotone" dataKey="val" stroke="#06b6d4" strokeWidth={2} fillOpacity={1} fill="url(#colorMem)" />
                          </AreaChart>
                        </ResponsiveContainer>
                      </div>
                    </div>

                  </div>

                </div>
              )}
            </>
          ) : (
            <div style={{ flex: 1, display: 'flex', flexDirection: 'column', alignItems: 'center', justifyContent: 'center', color: 'var(--text-dark)', gap: '1rem' }}>
              <TrendingUp size={48} />
              <span>Select or create a project profile to begin deployment configurations.</span>
            </div>
          )}
        </main>

      </div>

    </div>
  );
}
