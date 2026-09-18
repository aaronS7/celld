const tabs = [...document.querySelectorAll('[data-view]')];
function activateTab(tab) {
  tabs.forEach(button => {
    const active = button === tab;
    button.setAttribute('aria-selected', String(active));
    button.tabIndex = active ? 0 : -1;
    document.getElementById('view-' + button.dataset.view).hidden = !active;
  });
}
tabs.forEach((tab, index) => {
  tab.addEventListener('click', () => activateTab(tab));
  tab.addEventListener('keydown', event => {
    const keys = { ArrowRight: (index + 1) % tabs.length, ArrowLeft: (index + tabs.length - 1) % tabs.length, Home: 0, End: tabs.length - 1 };
    if (!(event.key in keys)) return;
    event.preventDefault();
    const next = tabs[keys[event.key]];
    activateTab(next);
    next.focus();
  });
});
const stages = [
  { desired: 'chat v1 / links v1', versions: [1, 1, 1], text: 'All nodes serve chat v1 and links v1. Their local generation counters need not match.' },
  { desired: 'chat v2 / links v1', versions: [1, 1, 1], text: 'The CAS commit publishes chat v2. No node has adopted it yet. A successful deploy means the catalog is published; node adoption happens later.' },
  { desired: 'chat v2 / links v1', versions: [2, 1, 1], text: 'Node A has prepared chat v2 and switched its snapshot. B and C still serve v1. A load balancer can reach either version. Links keeps its original pool on every node.' },
  { desired: 'chat v2 / links v1', versions: [2, 2, 2], text: 'All three nodes now serve chat v2 for new Worker requests. In-flight work and affected resident objects can still be transitioning under the existing safe-point policy. Links stays on v1.' },
  { desired: 'chat v2 / links v1', versions: [2, 1, 2], error: 1, text: 'Alternative outcome: chat v2 fails runtime construction on node B. B keeps its last-good v1 and reports worker_errors.chat. A fresh node without a previous good runtime would return 503 for chat. Monitor each app; node health alone is insufficient.' }
];
document.querySelectorAll('[data-stage]').forEach(button => button.addEventListener('click', () => {
  const stage = stages[Number(button.dataset.stage)];
  document.querySelectorAll('[data-stage]').forEach(b => b.setAttribute('aria-pressed', String(b === button)));
  document.getElementById('desired').textContent = stage.desired;
  document.querySelectorAll('#rollout-nodes .node-card').forEach((node, i) => {
    node.classList.toggle('updated', stage.versions[i] === 2);
    node.classList.toggle('error', stage.error === i);
    node.querySelector('strong').textContent = 'chat v' + stage.versions[i];
    node.querySelector('p').textContent = stage.error === i ? 'load failed · links v1 reused' : 'links v1 · reused';
  });
  document.getElementById('rollout-description').textContent = stage.text;
}));
const inputs = ['calc-nodes', 'calc-workers', 'calc-poll'].map(id => document.getElementById(id));
function calculate() {
  const values = inputs.map(input => Number(input.value));
  const valid = inputs.every((input, i) => input.value !== '' && Number.isInteger(values[i]) && values[i] >= Number(input.min) && values[i] <= Number(input.max));
  inputs.forEach(input => input.setAttribute('aria-invalid', String(!input.checkValidity() || input.value === '')));
  const [nodes, workers, poll] = values;
  document.getElementById('calc-reads').textContent = valid ? (nodes / poll).toLocaleString(undefined, { maximumFractionDigits: 2 }) : '—';
  document.getElementById('calc-pools').textContent = valid ? (nodes * workers).toLocaleString() : '—';
  document.getElementById('calc-loads').textContent = valid ? (nodes * workers).toLocaleString() : '—';
}
inputs.forEach(input => input.addEventListener('input', calculate));
calculate();
const search = document.getElementById('file-search');
function filterFiles() {
  const query = search.value.trim().toLowerCase();
  let count = 0;
  document.querySelectorAll('#file-rows tr').forEach(row => {
    const show = row.textContent.toLowerCase().includes(query);
    row.hidden = !show;
    count += Number(show);
  });
  document.getElementById('file-count').textContent = count + (count === 1 ? ' file' : ' files');
  document.getElementById('no-files').hidden = count !== 0;
}
search.addEventListener('input', filterFiles);
document.getElementById('clear-filter').addEventListener('click', () => { search.value = ''; filterFiles(); search.focus(); });
document.getElementById('print').addEventListener('click', () => window.print());
const links = [...document.querySelectorAll('nav a')];
const sections = links.map(a => document.querySelector(a.getAttribute('href')));
let ticking = false;
function trackSection() {
  let current = sections[0];
  for (const section of sections) if (section.getBoundingClientRect().top < 180) current = section;
  links.forEach(a => {
    const active = a.hash === '#' + current.id;
    a.classList.toggle('active', active);
    if (active) a.setAttribute('aria-current', 'location'); else a.removeAttribute('aria-current');
  });
  ticking = false;
}
window.addEventListener('scroll', () => { if (!ticking) { requestAnimationFrame(trackSection); ticking = true; } }, { passive: true });
trackSection();
fetch('/evidence.json').then(response => response.ok ? response.json() : Promise.reject()).then(data => {
  const tbody = document.getElementById('test-results');
  tbody.replaceChildren(...data.tests.map(test => {
    const row = document.createElement('tr');
    const command = document.createElement('td');
    const code = document.createElement('code');
    code.textContent = test.command;
    command.append(code);
    const status = document.createElement('td');
    const pill = document.createElement('span');
    pill.className = 'pill ' + (['passed', 'failed', 'blocked', 'running', 'pending'].includes(test.status) ? test.status : '');
    pill.textContent = test.status;
    status.append(pill);
    const detail = document.createElement('td');
    detail.textContent = test.detail;
    row.append(command, status, detail);
    return row;
  }));
}).catch(() => { /* Keep embedded results when offline. */ });
