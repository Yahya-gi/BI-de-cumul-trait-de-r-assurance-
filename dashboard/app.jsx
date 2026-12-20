// Dashboard React (sans build) : filtres croisés -> /api/* -> KPIs, série cumulée, carte du Maroc, capacités, qualité.
const { useState, useEffect, useRef, useMemo } = React;
const C = { g900: '#0b3d2e', g800: '#14573f', g700: '#1f7a55', g500: '#2f9e6f', g300: '#7cc4a1', g200: '#bfe3d0', g100: '#e6f4ec', k900: '#2b2f2d', k700: '#5a605d', k400: '#9aa09d' };
const SERIES = [C.g900, C.g700, C.g500, C.g300, C.k900, C.k700, C.k400, C.g800, '#4fb286', C.g200];   // 10 traités : verts + gris
const SYM = ['circle', 'rect', 'triangle', 'diamond', 'roundRect', 'arrow', 'pin', 'circle', 'rect', 'triangle'];
const colorOf = id => SERIES[(parseInt((id || '').slice(4)) - 1 + 10) % 10];
const symOf = id => SYM[(parseInt((id || '').slice(4)) - 1 + 10) % 10];
const fmt = n => { n = +n || 0; const a = Math.abs(n); return a >= 1e9 ? (n / 1e9).toFixed(2) + ' Md' : a >= 1e6 ? (n / 1e6).toFixed(1) + ' M' : a >= 1e3 ? (n / 1e3).toFixed(0) + ' k' : n.toFixed(0); };
const num = n => (+n || 0).toLocaleString('fr-FR', { maximumFractionDigits: 0 });
const pct = n => (+n || 0).toFixed(1) + ' %';
const toQS = f => { const p = new URLSearchParams(); Object.entries(f).forEach(([k, v]) => Array.isArray(v) ? v.forEach(x => p.append(k, x)) : v && p.set(k, v)); return p.toString(); };

function useApi(path, q, tick) {   // refetch à chaque changement de filtre ou tick
  const [d, setD] = useState(null);
  useEffect(() => { let on = true; fetch(`/api/${path}${path.includes('?') ? '&' : '?'}${q}`).then(r => r.json()).then(x => on && setD(x)).catch(console.error); return () => { on = false; }; }, [path, q, tick]);
  return d;
}
function Chart({ option, h = 320, onClick }) {   // wrapper ECharts
  const el = useRef(), ch = useRef();
  useEffect(() => { ch.current = echarts.init(el.current); const ro = new ResizeObserver(() => ch.current.resize()); ro.observe(el.current); return () => { ro.disconnect(); ch.current.dispose(); }; }, []);
  useEffect(() => { if (!ch.current) return; ch.current.setOption(option, true); ch.current.off('click'); onClick && ch.current.on('click', onClick); }, [option]);
  return <div ref={el} style={{ height: h }} />;
}
function MultiSelect({ label, options, value, onChange }) {
  const toggle = v => onChange(value.includes(v) ? value.filter(x => x !== v) : [...value, v]);
  return (<details className="ms"><summary>{label}{value.length ? <b> · {value.length}</b> : ''}</summary>
    <div className="ms-list">{(options || []).map(o => { const id = o.id ?? o, name = o.name ?? o; return <label key={id}><input type="checkbox" checked={value.includes(id)} onChange={() => toggle(id)} /> {name}</label>; })}</div></details>);
}
const Seg = ({ opts, value, onChange }) => <span className="seg">{opts.map(([k, l]) => <button key={k} className={value === k ? 'on' : ''} onClick={() => onChange(k)}>{l}</button>)}</span>;
const Kpi = ({ l, v, s }) => <div className="kpi"><span>{l}</span><b>{v}</b>{s && <i> {s}</i>}</div>;

function App() {
  const [f, setF] = useState({ cover_type: [], structure: [], cedant: [], lob: [], region: [], treaty: [], date_from: '', date_to: '' });
  const [tab, setTab] = useState('overview'), [metric, setMetric] = useState('gross'), [mapM, setMapM] = useState('claims');
  const [by, setBy] = useState('structure'), [tick, setTick] = useState(0), [auto, setAuto] = useState(true), [mapOk, setMapOk] = useState(false);
  const set = (k, v) => setF(p => ({ ...p, [k]: v }));
  const q = useMemo(() => toQS(f), [f]);
  const opts = useApi('filters', '', 0), kpi = useApi('kpis', q, tick), ts = useApi('timeseries', q, tick), reg = useApi('regions', q, tick),
    brk = useApi(`breakdown?by=${by}`, q, tick), cap = useApi('capacity', q, tick), last = useApi('latest', q, tick), dq = useApi('dq', '', tick);
  useEffect(() => { if (!auto) return; const i = setInterval(() => setTick(t => t + 1), 30000); return () => clearInterval(i); }, [auto]);   // refresh 30 s
  useEffect(() => { fetch('ma-regions.geojson').then(r => r.json()).then(g => { echarts.registerMap('MA', g); setMapOk(true); }); }, []);

  // ---- KPIs (capacité = somme des traités filtrés)
  const capT = (cap || []).reduce((a, r) => ({ c: a.c + r.capacity, d: a.d + r.ceded, p: a.p + r.ceded_premium }), { c: 0, d: 0, p: 0 });

  // ---- Série temporelle cumulée par traité (forward-fill sur l'axe des dates)
  const tsOpt = useMemo(() => {
    const rows = ts || [], dates = [...new Set(rows.map(r => r.date))].sort(), ids = [...new Set(rows.map(r => r.treaty_id))].sort(), by_ = {};
    rows.forEach(r => { (by_[r.treaty_id] = by_[r.treaty_id] || {})[r.date] = r[metric]; });
    return { color: SERIES, tooltip: { trigger: 'axis', valueFormatter: v => num(v) + ' MAD' }, legend: { type: 'scroll', top: 0, textStyle: { color: C.k900 } },
      grid: { left: 70, right: 20, top: 40, bottom: 70 }, xAxis: { type: 'category', data: dates, boundaryGap: false, axisLine: { lineStyle: { color: C.k700 } } },
      yAxis: { type: 'value', axisLabel: { formatter: fmt, color: C.k700 }, splitLine: { lineStyle: { color: C.g100 } } },
      dataZoom: [{ type: 'inside' }, { type: 'slider', height: 18, bottom: 8, borderColor: C.g200, fillerColor: 'rgba(31,122,85,.25)' }],
      series: ids.map(id => { let l = 0; return { name: id, type: 'line', symbol: symOf(id), symbolSize: 6, showSymbol: dates.length < 40, lineStyle: { color: colorOf(id), width: 2 }, itemStyle: { color: colorOf(id) },
        data: dates.map(d => { if (by_[id][d] != null) l = by_[id][d]; return l; }) }; }) };
  }, [ts, metric]);

  // ---- Carte choroplèthe (densité = vert clair -> foncé)
  const mapOpt = useMemo(() => {
    const data = (reg || []).map(r => ({ name: r.name, value: r[mapM], ...r })), mx = Math.max(1, ...data.map(d => d.value));
    return { tooltip: { formatter: p => p.data ? `<b>${p.name}</b><br/>${num(p.data.claims)} sinistres<br/>Brut : ${fmt(p.data.gross)} MAD<br/>Cédé : ${fmt(p.data.ceded)} MAD` : p.name },
      visualMap: { min: 0, max: mx, left: 8, bottom: 8, text: ['élevé', 'faible'], calculable: true, inRange: { color: [C.g100, C.g300, C.g500, C.g800, C.g900] }, textStyle: { color: C.k900 } },
      series: [{ type: 'map', map: 'MA', roam: true, aspectScale: 1, nameProperty: 'name', data, label: { show: false }, itemStyle: { areaColor: '#fff', borderColor: C.k700, borderWidth: .8 },
        emphasis: { label: { show: true, color: C.k900 }, itemStyle: { areaColor: C.g300 } }, select: { disabled: true } }] };
  }, [reg, mapM]);
  const regClick = p => p.name && set('region', f.region.includes(p.name) ? f.region.filter(x => x !== p.name) : [...f.region, p.name]);   // clic carte = filtre région

  const brkOpt = useMemo(() => { const r = [...(brk || [])].reverse(); return { tooltip: { trigger: 'axis', valueFormatter: v => num(v) + ' MAD' }, legend: { top: 0 }, grid: { left: 130, right: 20, top: 30, bottom: 20 },
    xAxis: { type: 'value', axisLabel: { formatter: fmt } }, yAxis: { type: 'category', data: r.map(x => x.name) },
    series: [{ name: 'Brut', type: 'bar', data: r.map(x => x.gross), itemStyle: { color: C.g800 } }, { name: 'Cédé', type: 'bar', data: r.map(x => x.ceded), itemStyle: { color: C.k400 } }] }; }, [brk]);

  const capSorted = useMemo(() => [...(cap || [])].sort((a, b) => b.ceded / (b.capacity || 1) - a.ceded / (a.capacity || 1)), [cap]);
  const capOpt = useMemo(() => { const r = [...capSorted].reverse(); return { tooltip: { valueFormatter: v => pct(v) }, grid: { left: 90, right: 40, top: 10, bottom: 25 }, xAxis: { type: 'value', max: v => Math.max(100, v.max), axisLabel: { formatter: '{value} %' } },
    yAxis: { type: 'category', data: r.map(x => x.treaty_id) }, series: [{ type: 'bar', data: r.map(x => ({ value: +(100 * x.ceded / (x.capacity || 1)).toFixed(1), itemStyle: { color: colorOf(x.treaty_id) } })),
      label: { show: true, position: 'right', formatter: p => p.value + ' %' }, markLine: { symbol: 'none', lineStyle: { color: C.k900, type: 'dashed' }, data: [{ xAxis: 100 }], label: { formatter: 'capacité' } } }] }; }, [capSorted]);

  const dqRows = (dq && dq.rows) || [], dqA = dqRows.filter(r => r.kind === 'anomaly'), dqR = dqRows.filter(r => r.kind === 'reject_reason');
  const dqOpt = { grid: { left: 130, right: 30, top: 10, bottom: 20 }, tooltip: {}, xAxis: { type: 'value' }, yAxis: { type: 'category', data: [...dqR].reverse().map(r => r.label) },
    series: [{ type: 'bar', data: [...dqR].reverse().map(r => r.n), itemStyle: { color: C.g800 }, label: { show: true, position: 'right' } }] };

  const reset = () => setF({ cover_type: [], structure: [], cedant: [], lob: [], region: [], treaty: [], date_from: '', date_to: '' });
  const dts = (opts && opts.dates) || {};
  return (<div>
    <header><h1>Réassurance · Suivi de la sinistralité des traités<small>Maroc · MAD</small></h1>
      <span><button className={'btn ' + (auto ? '' : 'off')} onClick={() => setAuto(!auto)}>{auto ? '● Auto 30 s' : '○ Auto off'}</button> <button className="btn" onClick={() => setTick(t => t + 1)}>Actualiser</button></span></header>
    <div className="bar">
      <MultiSelect label="Type de traité" options={opts && opts.cover_type} value={f.cover_type} onChange={v => set('cover_type', v)} />
      <MultiSelect label="Structure" options={opts && opts.structure} value={f.structure} onChange={v => set('structure', v)} />
      <MultiSelect label="Cédante" options={opts && opts.cedant} value={f.cedant} onChange={v => set('cedant', v)} />
      <MultiSelect label="Branche" options={opts && opts.lob} value={f.lob} onChange={v => set('lob', v)} />
      <MultiSelect label="Région" options={opts && opts.region} value={f.region} onChange={v => set('region', v)} />
      <MultiSelect label="Traité" options={opts && opts.treaties} value={f.treaty} onChange={v => set('treaty', v)} />
      <span className="muted">Du</span><input type="date" min={dts.mn} max={dts.mx} value={f.date_from} onChange={e => set('date_from', e.target.value)} />
      <span className="muted">au</span><input type="date" min={dts.mn} max={dts.mx} value={f.date_to} onChange={e => set('date_to', e.target.value)} />
      <button className="btn ghost" onClick={reset}>Réinitialiser</button></div>
    <nav>{[['overview', "Vue d'ensemble"], ['capacity', 'Capacités & traités'], ['quality', 'Qualité des données']].map(([k, l]) => <button key={k} className={tab === k ? 'on' : ''} onClick={() => setTab(k)}>{l}</button>)}</nav>
    <main>
      {tab !== 'quality' && kpi && <div className="kpis">
        <Kpi l="Sinistres" v={num(kpi.claims)} /><Kpi l="Montant brut" v={fmt(kpi.gross)} s="MAD" /><Kpi l="Part cédée" v={fmt(kpi.ceded)} s="MAD" />
        <Kpi l="Sévérité moyenne" v={fmt(kpi.avg_sev)} s="MAD" /><Kpi l="Plus gros sinistre" v={fmt(kpi.max_claim)} s="MAD" />
        <Kpi l="S/P (cédé / prime cédée)" v={pct(100 * capT.d / (capT.p || 1))} /><Kpi l="Capacité consommée" v={pct(100 * capT.d / (capT.c || 1))} s={'sur ' + fmt(capT.c)} /></div>}

      {tab === 'overview' && <>
        <div className="grid">
          <div className="card"><h3>Cumul des sinistres par traité <Seg opts={[['gross', 'Brut'], ['ceded', 'Cédé']]} value={metric} onChange={setMetric} /></h3>
            <div className="chips">{((opts && opts.treaties) || []).map(t => { const on = f.treaty.includes(t.id); return <button key={t.id} className="chip" style={{ borderColor: colorOf(t.id), background: on ? colorOf(t.id) : '#fff', color: on ? '#fff' : colorOf(t.id) }}
              onClick={() => set('treaty', on ? f.treaty.filter(x => x !== t.id) : [...f.treaty, t.id])}>{t.id}</button>; })}</div>
            <Chart option={tsOpt} h={340} /></div>
          <div className="card"><h3>Densité géographique <Seg opts={[['claims', 'Nombre'], ['gross', 'Montant']]} value={mapM} onChange={setMapM} /></h3>
            {mapOk ? <Chart option={mapOpt} h={400} onClick={regClick} /> : <p className="muted">Chargement de la carte…</p>}
            <small className="muted">Clic sur une région = filtre</small></div></div>
        <div className="grid two">
          <div className="card"><h3>Répartition <select value={by} onChange={e => setBy(e.target.value)}>{[['structure', 'Structure'], ['cedant', 'Cédante'], ['line_of_business', 'Branche'], ['peril', 'Péril'], ['status', 'Statut'], ['cover_type', 'Type']].map(([k, l]) => <option key={k} value={k}>{l}</option>)}</select></h3><Chart option={brkOpt} h={300} /></div>
          <div className="card"><h3>Derniers sinistres</h3><div className="scroll"><table><thead><tr><th>ID</th><th>Traité</th><th>Région</th><th>Péril</th><th>Statut</th><th className="n">Brut</th><th className="n">Cédé</th></tr></thead>
            <tbody>{(last || []).map(r => <tr key={r.id}><td>{r.id}</td><td>{r.treaty_id}</td><td>{r.region}</td><td>{r.peril}</td><td>{r.status}</td><td className="n">{fmt(r.gross)}</td><td className="n">{fmt(r.ceded)}</td></tr>)}</tbody></table></div></div></div></>}

      {tab === 'capacity' && <div className="grid">
        <div className="card"><h3>Capacités sinistrales de référence</h3><div className="scroll"><table><thead><tr><th>Traité</th><th>Type</th><th>Structure</th><th>Cédante</th><th className="n">Valeur assurée</th><th className="n">Priorité</th><th className="n">Portée</th><th className="n">Reconst.</th>
          <th className="n">Capacité réf.</th><th className="n">Cédé</th><th>Consommation</th><th className="n">S/P</th></tr></thead><tbody>
          {capSorted.map(r => { const u = 100 * r.ceded / (r.capacity || 1); return <tr key={r.treaty_id}><td><b style={{ color: colorOf(r.treaty_id) }}>●</b> {r.treaty_id} {r.treaty_name}</td><td>{r.cover_type === 'PROPORTIONAL' ? 'Prop.' : 'Non-prop.'}</td><td>{r.structure}</td><td>{r.cedant}</td>
            <td className="n">{fmt(r.tiv)}</td><td className="n">{r.retention ? fmt(r.retention) : '—'}</td><td className="n">{r.layer_limit ? fmt(r.layer_limit) : '—'}</td><td className="n">{r.reinstatements}</td><td className="n">{fmt(r.capacity)}</td><td className="n">{fmt(r.ceded)}</td>
            <td><div className="prog"><div style={{ width: Math.min(100, u) + '%' }} /></div>{pct(u)}</td><td className="n">{pct(100 * r.ceded / (r.ceded_premium || 1))}</td></tr>; })}</tbody></table></div>
          <small className="muted">Proportionnel : prime cédée × 65 % (LR cible) · Non-prop. : portée × (1 + reconstitutions). Cédé = périmètre filtré.</small></div>
        <div className="card"><h3>Capacité consommée (%)</h3><Chart option={capOpt} h={420} /></div></div>}

      {tab === 'quality' && <><div className="kpis"><Kpi l="Sinistres validés" v={num(dq && dq.clean)} /><Kpi l="Sinistres rejetés" v={num(dq && dq.rejected)} />
        <Kpi l="Taux de rejet" v={pct(100 * ((dq && dq.rejected) || 0) / (((dq && dq.clean) || 0) + ((dq && dq.rejected) || 0) || 1))} /></div>
        <div className="grid two"><div className="card"><h3>Anomalies injectées vs traitement Spark</h3><div className="scroll"><table><thead><tr><th>Anomalie</th><th className="n">Messages</th><th className="n">Corrigés</th><th className="n">Rejetés</th><th className="n">Traités</th></tr></thead>
          <tbody>{dqA.map(r => <tr key={r.label}><td>{r.label}</td><td className="n">{num(r.n)}</td><td className="n">{num(r.n_fixed)}</td><td className="n">{num(r.n_rejected)}</td><td className="n">{r.label === 'none' ? '—' : pct(100 * (r.n_fixed + r.n_rejected) / (r.n || 1))}</td></tr>)}</tbody></table></div></div>
          <div className="card"><h3>Motifs de rejet (quarantaine)</h3><Chart option={dqOpt} h={320} /></div></div></>}
    </main></div>);
}
ReactDOM.createRoot(document.getElementById('root')).render(<App />);
