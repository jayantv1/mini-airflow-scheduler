document.addEventListener('DOMContentLoaded', () => {
    let activeDAGID = null;
    let activeRunID = null;
    let activeTaskID = null;
    
    // Polling Intervals
    let statsInterval = null;
    let runDetailsInterval = null;
    let logsInterval = null;

    // DOM Elements
    const dagsList = document.getElementById('dags-list');
    const runsTableBody = document.querySelector('#runs-table tbody');
    const instancesTableBody = document.querySelector('#instances-table tbody');
    const instancesTitle = document.getElementById('instances-title');
    const terminalLogs = document.getElementById('terminal-logs-window');
    const workersPool = document.getElementById('workers-pool');

    // 1. Initial Load & Loops
    async function loadDAGs() {
        try {
            const res = await fetch('/api/dags');
            const dags = await res.json();
            
            dagsList.innerHTML = '';
            if (dags.length === 0) {
                dagsList.innerHTML = '<div class="placeholder-text">No DAGs registered. Upload DAG definition JSON via API.</div>';
                return;
            }

            dags.forEach(dag => {
                const item = document.createElement('div');
                item.className = `dag-item ${activeDAGID === dag.id ? 'active' : ''}`;
                
                item.innerHTML = `
                    <div style="display:flex; justify-content:space-between; align-items:center;">
                        <h3>${dag.id}</h3>
                        <button class="btn-trigger" data-dag="${dag.id}">Trigger Run</button>
                    </div>
                    <div class="dag-item-meta">
                        <span>Cron: ${dag.schedule}</span>
                        <span>Tasks: ${dag.tasks ? dag.tasks.length : 0}</span>
                    </div>
                `;
                
                // Trigger Run handler
                item.querySelector('.btn-trigger').addEventListener('click', (e) => {
                    e.stopPropagation();
                    triggerDAG(dag.id);
                });

                item.addEventListener('click', () => {
                    activeDAGID = dag.id;
                    document.querySelectorAll('.dag-item').forEach(el => el.classList.remove('active'));
                    item.classList.add('active');
                });

                dagsList.appendChild(item);
            });
        } catch (error) {
            console.error("Error fetching DAGs:", error);
        }
    }

    async function loadStats() {
        // Fetch Runs
        try {
            const runsRes = await fetch('/api/runs');
            const runs = await runsRes.json();
            
            runsTableBody.innerHTML = '';
            if (runs.length === 0) {
                runsTableBody.innerHTML = '<tr><td colspan="5" class="text-center placeholder-text">No runs logged. Trigger a DAG to execute.</td></tr>';
            } else {
                runs.forEach(run => {
                    const tr = document.createElement('tr');
                    tr.className = activeRunID === run.run_id ? 'active-row' : '';
                    tr.style.cursor = 'pointer';
                    
                    const badgeClass = run.state.toLowerCase();
                    const startTime = new Date(run.start_time).toLocaleString();

                    tr.innerHTML = `
                        <td class="font-mono"><strong>${run.run_id}</strong></td>
                        <td class="font-mono">${run.dag_id}</td>
                        <td><span class="state-badge ${badgeClass}">${run.state}</span></td>
                        <td>${startTime}</td>
                        <td><button class="btn-small btn-inspect" data-run="${run.run_id}">Inspect</button></td>
                    `;

                    const inspectRow = () => {
                        activeRunID = run.run_id;
                        document.querySelectorAll('#runs-table tbody tr').forEach(el => el.classList.remove('active-row'));
                        tr.classList.add('active-row');
                        instancesTitle.textContent = `Task Instances for Run: ${run.run_id}`;
                        loadRunDetails(run.run_id);
                    };

                    tr.addEventListener('click', inspectRow);
                    tr.querySelector('.btn-inspect').addEventListener('click', (e) => {
                        e.stopPropagation();
                        inspectRow();
                    });

                    runsTableBody.appendChild(tr);
                });
            }
        } catch (error) {
            console.error("Error loading runs:", error);
        }

        // Fetch Workers
        try {
            const workersRes = await fetch('/api/workers');
            const workers = await workersRes.json();

            workersPool.innerHTML = '';
            if (workers.length === 0) {
                workersPool.innerHTML = '<div class="placeholder-text">No active worker nodes registered. Run worker binary.</div>';
                return;
            }

            workers.forEach(w => {
                const card = document.createElement('div');
                card.className = 'worker-card';
                
                const isOnline = w.status === 'ONLINE';
                const statusClass = isOnline ? 'online' : 'dead';
                
                const percentage = (w.active_tasks / w.capacity) * 100;

                card.innerHTML = `
                    <div class="worker-header">
                        <span class="font-mono">${w.id}</span>
                        <span class="worker-node-status ${statusClass}">${w.status}</span>
                    </div>
                    <div class="worker-capacity">
                        Load: ${w.active_tasks} / ${w.capacity} tasks
                    </div>
                    <div class="worker-progress-bar-container">
                        <div class="worker-progress-bar" style="width: ${percentage}%;"></div>
                    </div>
                `;
                workersPool.appendChild(card);
            });
        } catch (error) {
            console.error("Error loading workers:", error);
        }
    }

    async function loadRunDetails(runID) {
        if (!runID) return;
        try {
            const res = await fetch(`/api/runs/details?run_id=${runID}`);
            const tasks = await res.json();

            instancesTableBody.innerHTML = '';
            if (tasks.length === 0) {
                instancesTableBody.innerHTML = '<tr><td colspan="5" class="text-center placeholder-text">No task instances found.</td></tr>';
                return;
            }

            tasks.forEach(t => {
                const tr = document.createElement('tr');
                const badgeClass = t.state.toLowerCase();
                const worker = t.worker_id ? t.worker_id : 'unassigned';

                tr.innerHTML = `
                    <td class="font-mono"><strong>${t.task_id}</strong></td>
                    <td><span class="state-badge ${badgeClass}">${t.state}</span></td>
                    <td class="font-mono">${worker}</td>
                    <td>${t.retry_count}</td>
                    <td><button class="btn-small btn-logs" data-task="${t.task_id}">View Logs</button></td>
                `;

                tr.querySelector('.btn-logs').addEventListener('click', () => {
                    activeTaskID = t.task_id;
                    loadLogs(runID, t.task_id);
                });

                instancesTableBody.appendChild(tr);
            });
        } catch (error) {
            console.error("Error loading run details:", error);
        }
    }

    async function loadLogs(runID, taskID) {
        if (!runID || !taskID) return;
        try {
            const res = await fetch(`/api/runs/logs?run_id=${runID}&task_id=${taskID}`);
            const logsText = await res.text();
            
            terminalLogs.innerHTML = '';
            if (logsText.trim() === '') {
                terminalLogs.innerHTML = '<div class="terminal-line placeholder">Task has not produced any logs yet...</div>';
            } else {
                terminalLogs.textContent = logsText;
                // Auto scroll to bottom of logs
                terminalLogs.scrollTop = terminalLogs.scrollHeight;
            }
        } catch (error) {
            console.error("Error fetching logs:", error);
        }
    }

    async function triggerDAG(dagID) {
        try {
            const res = await fetch(`/api/dags/trigger?dag_id=${dagID}`, { method: 'POST' });
            const data = await res.json();
            
            activeRunID = data.run_id;
            loadStats();
            
            // Highlight runs inspection panel for the triggered run
            instancesTitle.textContent = `Task Instances for Run: ${data.run_id}`;
            loadRunDetails(data.run_id);
            
            console.log(`Triggered DAG Run: ${data.run_id}`);
        } catch (error) {
            console.error("Failed to trigger DAG:", error);
        }
    }

    // Polling Intervals setup
    loadDAGs();
    loadStats();
    statsInterval = setInterval(loadStats, 2000);
    
    // Poll details and logs if active inspect targets selected
    setInterval(() => {
        if (activeRunID) {
            loadRunDetails(activeRunID);
        }
        if (activeRunID && activeTaskID) {
            loadLogs(activeRunID, activeTaskID);
        }
    }, 1500);
});
