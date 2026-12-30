const RECENT_MATCHES = 100;
const RECENT_FORM = 10;
const EXPERIMENTS_SHOWN = 8;
const GOAL_BIN_MINUTES = 2;
const GOAL_MATCH_MINUTES = 10;

const IBIS = '#0969da';
const TIGERS = '#cf222e';
const DRAW = '#c9d1d9';

const OUTCOMES = {
  win: { label: '勝ち', short: '勝' },
  draw: { label: '引き分け', short: '分' },
  loss: { label: '負け', short: '敗' },
};

// 名前は crane の scripts/match/summarize_matches.py に合わせる
const FOUL_NAMES = {
  BOT_CRASH_UNIQUE: '衝突',
  BOT_KICKED_BALL_TOO_FAST: '球速超過',
  KEEPER_HELD_BALL: 'キーパーの保持',
  PLACEMENT_FAILED: 'ボール配置の失敗',
  BOT_INTERFERED_PLACEMENT: 'ボール配置の妨害',
  BOT_DRIBBLED_BALL_TOO_FAR: '長すぎるドリブル',
  ATTACKER_DOUBLE_TOUCHED_BALL: '二度触り',
  DEFENDER_TOO_CLOSE_TO_KICK_POINT: '再開時に近づきすぎ',
  ATTACKER_TOO_CLOSE_TO_DEFENSE_AREA: '再開時に相手エリアへ近づきすぎ',
  ATTACKER_TOUCHED_BALL_IN_DEFENSE_AREA: '相手エリア内で球に接触',
  DEFENDER_IN_DEFENSE_AREA: '自陣エリアへの侵入',
  BOT_TOO_FAST_IN_STOP: '停止中の速度超過',
  TOO_MANY_ROBOTS: '台数超過',
};
const BALL_OUT_NAMES = {
  BALL_LEFT_FIELD_TOUCH_LINE: 'タッチラインから出した',
  BALL_LEFT_FIELD_GOAL_LINE: 'ゴールラインから出した',
};
const PENALTY_NAMES = {
  MULTIPLE_FOULS: '反則の累積（カード）',
  MULTIPLE_CARDS: 'カードの累積',
};
const OTHER_NAMES = {
  INVALID_GOAL: '取り消されたゴール',
  PENALTY_KICK_FAILED: 'PKの失敗',
};
const EVENT_NAMES = { ...FOUL_NAMES, ...BALL_OUT_NAMES, ...PENALTY_NAMES, ...OTHER_NAMES };

// ---------------------------------------------------------------- 部品

/** 要素を作る。文字は必ず textContent で入れる（ブランチ名や条件名は外部の入力）。 */
function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (key === 'onclick') node.addEventListener('click', value);
    else if (key === 'style') Object.assign(node.style, value);
    else node.setAttribute(key, value);
  }
  node.append(...children.filter((c) => c != null));
  return node;
}

function svg(tag, attrs = {}, ...children) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  node.append(...children);
  return node;
}

const byId = (id) => document.getElementById(id);
const sum = (values) => values.reduce((a, b) => a + b, 0);
const mean = (values) => (values.length ? sum(values) / values.length : 0);
const percent = (part, whole) => Math.round((part / whole) * 100);
const signed = (value) => `${value > 0 ? '+' : value < 0 ? '−' : '±'}${Math.abs(value).toFixed(2)}`;
const clock = (sec) => `${Math.floor(sec / 60)}:${String(Math.floor(sec % 60)).padStart(2, '0')}`;
const runUrl = (id) => `https://github.com/ibis-ssl/crane/actions/runs/${id}`;

const dateFormat = new Intl.DateTimeFormat('ja-JP', {
  timeZone: 'Asia/Tokyo', year: 'numeric', month: '2-digit', day: '2-digit',
});
const timeFormat = new Intl.DateTimeFormat('ja-JP', {
  timeZone: 'Asia/Tokyo', month: 'numeric', day: 'numeric', hour: '2-digit', minute: '2-digit',
});
const dayOf = (match) => dateFormat.format(new Date(match.date));
const timeOf = (item) => timeFormat.format(new Date(item.date));

function outcomeOf(match) {
  if (match.score_ibis > match.score_tigers) return 'win';
  return match.score_ibis < match.score_tigers ? 'loss' : 'draw';
}

function recordOf(matches) {
  const count = (kind) => matches.filter((m) => outcomeOf(m) === kind).length;
  return { total: matches.length, wins: count('win'), draws: count('draw'), losses: count('loss') };
}

const recordText = (r) => `${r.wins}勝 ${r.draws}分 ${r.losses}敗`;
const scoreText = (m) => `${m.score_ibis} - ${m.score_tigers}`;
// 比較対象の名前には、40桁のコミットIDがそのまま入ることがある
const shorten = (text) => text.replace(/\b([0-9a-f]{7})[0-9a-f]{33}\b/g, '$1');
const labelOf = (m) => shorten(m.condition || m.branch);

/** 割合の95%区間（Wilson）。 */
function wilson(count, total) {
  const z = 1.96;
  const p = count / total;
  const center = p + (z * z) / (2 * total);
  const half = z * Math.sqrt((p * (1 - p)) / total + (z * z) / (4 * total * total));
  const scale = 1 + (z * z) / total;
  return [(center - half) / scale, (center + half) / scale];
}

function band(record, thin = false) {
  const parts = [['win', record.wins], ['draw', record.draws], ['loss', record.losses]];
  const node = el('div', {
    class: `mt-band${thin ? ' is-thin' : ''}`, role: 'img', 'aria-label': recordText(record),
  });
  for (const [kind, count] of parts) {
    if (!count) continue;
    const share = percent(count, record.total);
    const wide = share >= (thin ? 10 : 8);
    node.append(el('span', {
      class: `mt-${kind}`, style: { flex: `${count} 0 0`, ...(wide ? {} : { padding: 0 }) },
      title: `${OUTCOMES[kind].label} ${count}試合（${share}%）`,
    }, wide ? String(count) : ''));
  }
  return node;
}

function legend(items) {
  return el('div', { class: 'mt-legend' }, ...items.map(([color, name]) =>
    el('span', {}, el('span', { class: 'mt-swatch', style: { background: color } }), name)));
}

const outcomeLegend = () => legend([[IBIS, '勝ち'], [DRAW, '引き分け'], [TIGERS, '負け']]);

function table(headers, rows) {
  return el('table', {},
    el('thead', {}, el('tr', {}, ...headers.map((h) => el('th', { scope: 'col' }, h)))),
    el('tbody', {}, ...rows.map((row) => el('tr', {}, ...row.map((c) => el('td', {}, String(c)))))));
}

function drawChart(id, options) {
  if (typeof ApexCharts === 'undefined') {
    byId(id).textContent = 'グラフの部品を読み込めませんでした。';
    return;
  }
  new ApexCharts(byId(id), {
    dataLabels: { enabled: false },
    ...options,
    chart: {
      background: 'transparent', foreColor: '#57606a', fontFamily: 'inherit',
      toolbar: { show: false }, zoom: { enabled: false }, animations: { enabled: false },
      ...options.chart,
    },
    grid: { borderColor: '#d8dee4' },
    legend: { position: 'top', horizontalAlign: 'left', ...options.legend },
  }).render();
}

// ---------------------------------------------------------------- 各節

function renderNow({ regular }) {
  const recent = regular.slice(-RECENT_MATCHES);
  const target = byId('now');
  if (!recent.length) {
    target.textContent = 'develop の試合がまだありません。';
    return;
  }
  const record = recordOf(recent);
  const [low, high] = wilson(record.wins, record.total);
  const form = recent.slice(-RECENT_FORM);
  const minutes = sum(recent.map((m) => m.duration_sec)) / 60;
  const per10 = (key) => ((sum(recent.map((m) => m[key])) / minutes) * 10).toFixed(2);
  const lengths = [...new Set(recent.map((m) => m.minutes).filter(Boolean))].sort((a, b) => a - b);
  const versions = [...new Set(recent.map((m) => m.sha || '不明'))];
  const stat = (name, value) => el('div', {}, el('dt', {}, name), el('dd', {}, value));

  target.append(
    el('div', { class: 'mt-hero' },
      el('div', { class: 'mt-hero-value' }, el('small', {}, '勝率'), `${percent(record.wins, record.total)}%`),
      el('div', { class: 'mt-hero-text' },
        `develop の直近${record.total}試合で ${recordText(record)}。`,
        el('br'),
        versions.length > 3 ? `対象は${versions.length}つの版。` : `対象の版は ${versions.join('、')}。`,
        lengths.length ? `試合時間は${lengths.join('分・')}分。` : null,
        `偶然のぶれを考えると、勝率は ${Math.round(low * 100)}〜${Math.round(high * 100)}% とみられます（95%区間）。`)),
    band(record),
    outcomeLegend(),
    el('dl', { class: 'mt-stats' },
      stat('負けなかった割合', `${percent(record.wins + record.draws, record.total)}%`),
      stat('得点（実時間10分あたり）', per10('score_ibis')),
      stat('失点（実時間10分あたり）', per10('score_tigers')),
      el('div', { class: 'mt-stats-wide' },
        el('dt', {}, `直近${form.length}試合（右が最新）`),
        el('dd', { class: 'mt-form' }, ...form.map((m) => el('button', {
          type: 'button', class: `mt-${outcomeOf(m)}`, onclick: () => openMatch(m),
          title: `${timeOf(m)} ${scoreText(m)}`,
          'aria-label': `${timeOf(m)} ${scoreText(m)} ${OUTCOMES[outcomeOf(m)].label}。試合の流れを開く`,
        }, OUTCOMES[outcomeOf(m)].short))))));
}

function renderTrend({ regular }) {
  const days = groupDays(regular);
  const rows = days.map(([day, matches]) => {
    const minutes = sum(matches.map((m) => m.duration_sec)) / 60;
    return {
      day: day.slice(5),
      record: recordOf(matches),
      scored: (sum(matches.map((m) => m.score_ibis)) / minutes) * 10,
      conceded: (sum(matches.map((m) => m.score_tigers)) / minutes) * 10,
    };
  });
  const categories = rows.map((r) => r.day);
  const withCount = (value, { dataPointIndex }) =>
    (dataPointIndex >= 0 ? `${value}（${rows[dataPointIndex].record.total}試合）` : value);
  const ruleChange = categories.includes('12/26')
    ? { xaxis: [{ x: '12/26', borderColor: '#57606a', strokeDashArray: 4, label: { text: '#1682', orientation: 'horizontal', style: { color: '#24292f', background: '#fff' } } }] }
    : {};

  drawChart('trend-results', {
    series: [['勝ち', 'wins'], ['引き分け', 'draws'], ['負け', 'losses']]
      .map(([name, key]) => ({ name, data: rows.map((r) => r.record[key]) })),
    chart: { type: 'bar', height: 280, stacked: true, stackType: '100%' },
    colors: [IBIS, DRAW, TIGERS],
    plotOptions: { bar: { columnWidth: rows.length < 10 ? '24px' : '60%' } },
    stroke: { width: 2, colors: ['#f6f8fa'] },
    xaxis: { categories, tooltip: { enabled: false } },
    yaxis: { tickAmount: 4, labels: { formatter: (v) => `${Math.round(v)}%` } },
    tooltip: { shared: true, intersect: false, x: { formatter: withCount }, y: { formatter: (v) => `${v}試合` } },
  });
  drawChart('trend-goals', {
    series: [
      { name: 'ibis の得点', data: rows.map((r) => r.scored) },
      { name: 'TIGERs の得点', data: rows.map((r) => r.conceded) },
    ],
    chart: { type: 'line', height: 280 },
    colors: [IBIS, TIGERS],
    stroke: { width: 2, curve: 'straight' },
    markers: { size: 5, strokeColors: '#f6f8fa', strokeWidth: 2 },
    annotations: ruleChange,
    xaxis: { categories, tooltip: { enabled: false } },
    yaxis: { min: 0, tickAmount: 4, labels: { formatter: (v) => v.toFixed(1) } },
    tooltip: { shared: true, intersect: false, x: { formatter: withCount }, y: { formatter: (v) => `${v.toFixed(2)}点` } },
  });
  byId('trend-table').append(table(
    ['日付', '試合数', '勝', '分', '敗', '得点/10分', '失点/10分'],
    rows.map((r) => [r.day, r.record.total, r.record.wins, r.record.draws, r.record.losses,
      r.scored.toFixed(2), r.conceded.toFixed(2)])));
}

function groupDays(matches) {
  const days = new Map();
  for (const m of matches) days.set(dayOf(m), [...(days.get(dayOf(m)) ?? []), m]);
  return [...days];
}

/** 同じ版を同じ試合数だけ戦わせた比較対象から、勝利数のぶれを示す。 */
function noiseText(experiments) {
  const groups = new Map();
  for (const { baseline } of experiments) {
    if (!baseline.sha) continue;
    const key = `${baseline.sha}/${baseline.total}`;
    groups.set(key, [...(groups.get(key) ?? []), baseline]);
  }
  const largest = [...groups.values()].sort((a, b) => b.length - a.length)[0];
  if (!largest || largest.length < 3) return '';
  const wins = largest.map((b) => b.wins);
  return `読み方の目安: まったく同じ版（${largest[0].sha}）を${largest[0].total}試合ずつ${largest.length}回戦わせても、`
    + `勝利数は${Math.min(...wins)}〜${Math.max(...wins)}とぶれました。数勝の差は偶然でも起こります。`;
}

function verdictOf({ low, high }, isMixed) {
  if (isMixed) return '対戦環境が途中で変わったため、判定できません';
  if (low == null) return '試合数が少なく、判定できません';
  if (low > 0) return '変更版が優勢';
  if (high < 0) return '比較対象が優勢';
  return '差があるとは言えない';
}

function intervalPlot({ diff, low, high }, limit) {
  const x = (value) => 50 + (Math.max(-limit, Math.min(limit, value)) / limit) * 48;
  const pc = (value) => `${x(value)}%`;
  const plot = svg('svg', { role: 'img', 'aria-label': `得失点差の差 ${signed(diff)}` });
  plot.append(
    svg('line', { x1: '2%', x2: '98%', y1: 12, y2: 12, stroke: '#d8dee4' }),
    svg('line', { x1: '50%', x2: '50%', y1: 2, y2: 22, stroke: '#57606a', 'stroke-width': 1.5, 'stroke-dasharray': '4 3' }));
  if (low != null) {
    plot.append(svg('line', { x1: pc(low), x2: pc(high), y1: 12, y2: 12, stroke: '#24292f', 'stroke-width': 2 }));
  }
  plot.append(svg('circle', { cx: pc(diff), cy: 12, r: 5, fill: '#24292f', stroke: '#f6f8fa', 'stroke-width': 2 }));
  for (const [value, anchor] of [[-limit, 'start'], [0, 'middle'], [limit, 'end']]) {
    const label = svg('text', { x: pc(value), y: 33, 'text-anchor': anchor, 'font-size': 11, fill: '#57606a' });
    label.textContent = value === 0 ? '0' : signed(value).replace('.00', '');
    plot.append(label);
  }
  return plot;
}

function renderExperiments({ experiments }) {
  const shown = experiments.filter((e) => !e.is_short).reverse();
  const target = byId('ab-list');
  if (!shown.length) {
    target.textContent = 'A/B実験がまだありません。';
    return;
  }
  byId('ab-noise').textContent = noiseText(shown);
  const limit = Math.max(1, Math.ceil(Math.max(...shown.flatMap(({ goal_difference: g }) =>
    [g.diff, g.low ?? 0, g.high ?? 0].map(Math.abs)))));

  const side = (name, record) => el('div', { class: 'mt-ab-side' }, name, band(record, true));
  const rows = shown.map((e) => {
    const g = e.goal_difference;
    const range = g.low == null ? '' : `（95%区間 ${signed(g.low)}〜${signed(g.high)}）`;
    return el('article', { class: 'mt-ab' },
      el('div', {},
        el('div', { class: 'mt-ab-name' }, shorten(e.variant.name)),
        el('div', { class: 'mt-ab-meta' }, `${timeOf(e)}・${e.minutes}分・${e.branch}`),
        el('a', { class: 'mt-ab-meta', href: runUrl(e.run_id), target: '_blank', rel: 'noopener' }, `run #${e.run_id}`)),
      el('div', {}, side('変更版', e.variant), side('比較対象', e.baseline)),
      el('div', {},
        intervalPlot(g, limit),
        el('div', { class: 'mt-ab-verdict' }, el('strong', {}, verdictOf(g, e.is_mixed_environment)), ` ${signed(g.diff)}${range}`)));
  });
  target.append(outcomeLegend(), ...rows.slice(0, EXPERIMENTS_SHOWN));
  if (rows.length > EXPERIMENTS_SHOWN) {
    target.append(el('details', { class: 'mt-details' },
      el('summary', {}, `以前の実験 ${rows.length - EXPERIMENTS_SHOWN} 件を見る`), ...rows.slice(EXPERIMENTS_SHOWN)));
  }
}

/** 決勝点（相手の最終得点を上回った1点）の時刻。 */
function winningGoalTime(match) {
  let ours = 0;
  for (const [t, team] of match.goals) {
    if (team === 'ours' && ++ours === match.score_tigers + 1) return t;
  }
  return null;
}

function longestUnbeaten(matches) {
  let best = [];
  let current = [];
  for (const m of matches) {
    current = outcomeOf(m) === 'loss' ? [] : [...current, m];
    if (current.length > best.length) best = current;
  }
  return best;
}

function renderRecords({ long, regular }) {
  // 同じ値なら、先に達成した試合を選ぶ
  const best = (matches, score) => matches.reduce(
    (top, m) => (top === null || score(m) > score(top) ? m : top), null);
  const wins = long.filter((m) => outcomeOf(m) === 'win');
  const timed = long.filter((m) => m.goals);
  const timedWins = timed.filter((m) => outcomeOf(m) === 'win');
  const firstOwnGoal = (m) => m.goals.find(([, team]) => team === 'ours')?.[0] ?? Infinity;
  const comebacks = timedWins.filter((m) => m.goals[0][1] === 'theirs');
  const streak = longestUnbeaten(regular);

  const cards = [];
  const add = (label, match, value, text, note = '') => {
    if (!match) return;
    cards.push(el('button', { type: 'button', class: 'mt-record', onclick: () => openMatch(match) },
      el('span', { class: 'mt-record-label' }, label),
      el('span', { class: 'mt-record-value' }, value(match)),
      el('span', { class: 'mt-record-text' }, text ? text(match) : `${timeOf(match)}・${labelOf(match)}`),
      note ? el('span', { class: 'mt-record-label' }, note) : null));
  };
  const timedNote = '※ ゴール時刻が残る試合のみ';
  const context = (m) => `${scoreText(m)}・${timeOf(m)}・${labelOf(m)}`;

  add('集計期間での初勝利', wins[0], scoreText);
  add('最多得点', best(long, (m) => m.score_ibis), (m) => `${m.score_ibis}点`, context);
  add('最大の点差で勝利', best(wins, (m) => m.score_ibis - m.score_tigers), scoreText);
  add('最速ゴール', best(timed.filter((m) => m.score_ibis > 0), (m) => -firstOwnGoal(m)),
    (m) => `開始${firstOwnGoal(m).toFixed(1)}秒`, context, timedNote);
  add('最も遅い決勝点', best(timedWins, winningGoalTime),
    (m) => `開始${clock(winningGoalTime(m))}`, context, timedNote);
  add(`逆転勝ち（全${comebacks.length}試合）`, comebacks.at(-1), scoreText,
    (m) => `直近は ${timeOf(m)}・${labelOf(m)}`, timedNote);
  if (streak.length > 1) {
    const record = recordOf(streak);
    cards.push(el('div', { class: 'mt-record' },
      el('span', { class: 'mt-record-label' }, '最長の連続無敗（develop）'),
      el('span', { class: 'mt-record-value' }, `${streak.length}試合`),
      el('span', { class: 'mt-record-text' }, `${record.wins}勝 ${record.draws}分・${timeOf(streak[0])}〜${timeOf(streak.at(-1))}`),
      el('span', { class: 'mt-record-label' }, '※ 同時に走った試合は、試合番号の順に数えます')));
  }
  byId('records').append(...cards);
}

function renderGoalTimes({ long }) {
  const matches = long.filter((m) => m.goals && m.minutes === GOAL_MATCH_MINUTES);
  const goals = matches.flatMap((m) => m.goals);
  if (!goals.length) {
    byId('goal-times-lead').textContent = 'ゴール時刻の記録がまだありません。';
    return;
  }
  const binSec = GOAL_BIN_MINUTES * 60;
  const bins = Math.floor(Math.max(...goals.map(([t]) => t)) / binSec) + 1;
  const countOf = (side) => {
    const counts = Array(bins).fill(0);
    for (const [t, team] of goals) if (team === side) counts[Math.floor(t / binSec)] += 1;
    return counts;
  };
  const ours = countOf('ours');
  const theirs = countOf('theirs');
  const early = (counts) => `${sum(counts)}点中${counts[0]}点（${sum(counts) ? percent(counts[0], sum(counts)) : 0}%）`;
  const opening = (side) => goals.filter(([t, team]) => team === side && t < 10).length;
  byId('goal-times-lead').textContent =
    `10分の試合 ${matches.length}試合の全ゴール。開始${GOAL_BIN_MINUTES}分に入ったのは、`
    + `ibis が${early(ours)}、TIGERs が${early(theirs)}です。`
    + `そのうち開始10秒以内は、ibis が${opening('ours')}点、TIGERs が${opening('theirs')}点でした。`;

  const limit = Math.ceil(Math.max(...ours, ...theirs) / 20) * 20;
  drawChart('goal-times', {
    series: [
      { name: 'ibis の得点', data: ours },
      { name: 'TIGERs の得点', data: theirs.map((v) => -v) },
    ],
    chart: { type: 'bar', height: 320, stacked: true },
    colors: [IBIS, TIGERS],
    plotOptions: { bar: { columnWidth: '45%' } },
    dataLabels: { enabled: true, formatter: (v) => (v ? Math.abs(v) : ''), style: { colors: ['#fff'], fontWeight: 600 } },
    xaxis: {
      categories: ours.map((_, i) => `${i * GOAL_BIN_MINUTES}〜${(i + 1) * GOAL_BIN_MINUTES}分`),
      tooltip: { enabled: false },
    },
    yaxis: { min: -limit, max: limit, tickAmount: 4, // 同じ文字の目盛りは省かれるので、下側には見えない文字を足して区別する
      labels: { formatter: (v) => `${Math.abs(Math.round(v))}${v < 0 ? '\u200b' : ''}` } },
    tooltip: { shared: true, intersect: false, y: { formatter: (v) => `${Math.abs(v)}点` } },
  });
}

function renderDuel({ regular }) {
  if (!regular.length) {
    byId('duel-lead').textContent = 'develop の試合がまだありません。';
    return;
  }
  byId('duel-lead').textContent = `develop の${regular.length}試合の、1試合あたりの平均回数。`;
  const average = (team, event) => mean(regular.map((m) => m[team].events[event] ?? 0));
  const known = { ...BALL_OUT_NAMES, ...PENALTY_NAMES, ...OTHER_NAMES };
  const seen = new Set(regular.flatMap((m) => [...Object.keys(m.ibis.events), ...Object.keys(m.tigers.events)]));
  const groups = [
    ['反則', [...seen].filter((e) => !(e in known))],
    ['ボールを外に出した', Object.keys(BALL_OUT_NAMES)],
    ['累積による罰', Object.keys(PENALTY_NAMES)],
  ].map(([title, events]) => [title, events
    .map((e) => ({ name: EVENT_NAMES[e] ?? e, ibis: average('ibis', e), tigers: average('tigers', e) }))
    .filter((r) => r.ibis + r.tigers > 0)
    .sort((a, b) => b.ibis + b.tigers - (a.ibis + a.tigers))]);
  const max = Math.max(...groups.flatMap(([, rows]) => rows.flatMap((r) => [r.ibis, r.tigers])));

  const number = (v) => (v > 0 && v < 0.1 ? '<0.1' : v.toFixed(1));
  const bar = (team, value) => el('div', { class: `mt-duel-bar is-${team}` },
    value ? el('span', { style: { width: `max(2px, ${(value / max) * 100}%)` } }) : null);
  const target = byId('duel');
  target.className = 'mt-duel';
  target.append(el('div', { class: 'mt-duel-row is-head' },
    el('span'), el('span', { class: 'mt-duel-left' }, 'ibis'), el('span'), el('span', {}, 'TIGERs'), el('span')));
  for (const [title, rows] of groups) {
    if (!rows.length) continue;
    target.append(el('h3', {}, title), ...rows.map((r) => el('div', { class: 'mt-duel-row' },
      el('span', { class: 'mt-duel-left' }, number(r.ibis)), bar('ibis', r.ibis),
      el('span', { class: 'mt-duel-name' }, r.name),
      bar('tigers', r.tigers), el('span', {}, number(r.tigers)))));
  }
}

function renderTable({ matches }) {
  if (typeof Tabulator === 'undefined') {
    byId('match-table').textContent = '表の部品を読み込めませんでした。';
    return;
  }
  const rows = matches.map((m, order) => ({
    order,
    time: timeOf(m),
    score: scoreText(m),
    outcome: outcomeOf(m),
    label: labelOf(m),
    kind: m.is_develop ? 'develop' : 'experiment',
    minutes: Math.round(m.duration_sec / 60),
    cards: `${m.ibis.yellow_cards} / ${m.tigers.yellow_cards}`,
    match: m,
  }));
  const grid = new Tabulator('#match-table', {
    layout: 'fitColumns',
    pagination: true,
    paginationSize: 20,
    placeholder: '条件に合う試合がありません',
    initialSort: [{ column: 'time', dir: 'desc' }],
    langs: { ja: { pagination: { first: '最初', prev: '前へ', next: '次へ', last: '最後' } } },
    locale: 'ja',
    data: rows,
    columns: [
      { title: '日時', field: 'time', minWidth: 110, sorter: (a, b, x, y) => x.getData().order - y.getData().order },
      { title: 'ibis - TIGERs', field: 'score', minWidth: 110, hozAlign: 'center', headerSort: false },
      {
        title: '結果', field: 'outcome', minWidth: 90, hozAlign: 'center', headerSort: false,
        formatter: (cell) => el('span', { class: `mt-badge mt-${cell.getValue()}` }, OUTCOMES[cell.getValue()].label),
      },
      { title: '版・条件', field: 'label', minWidth: 200, widthGrow: 3 },
      { title: '実時間（分）', field: 'minutes', minWidth: 100, hozAlign: 'right' },
      { title: 'カード ibis / TIGERs', field: 'cards', minWidth: 150, hozAlign: 'center', headerSort: false },
      {
        title: '試合の流れ', field: 'match', minWidth: 100, hozAlign: 'center', headerSort: false,
        formatter: (cell) => el('button', { type: 'button', class: 'mt-button', onclick: () => openMatch(cell.getValue()) }, '開く'),
      },
    ],
  });

  const kind = byId('filter-kind');
  const outcome = byId('filter-outcome');
  const apply = () => {
    const filters = [];
    if (kind.value !== 'all') filters.push({ field: 'kind', type: '=', value: kind.value });
    if (outcome.value !== 'all') filters.push({ field: 'outcome', type: '=', value: outcome.value });
    grid.setFilter(filters);
  };
  grid.on('dataFiltered', (_, filtered) => { byId('filter-count').textContent = `${filtered.length}試合`; });
  grid.on('tableBuilt', apply);
  kind.addEventListener('change', apply);
  outcome.addEventListener('change', apply);
}

// ---------------------------------------------------------------- 試合の流れ

const timelineCache = new Map();
let openedMatch = null;

async function loadTimeline(match) {
  if (!timelineCache.has(match.run_id)) {
    const res = await fetch(`match-timelines/${match.run_id}.json`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    timelineCache.set(match.run_id, await res.json());
  }
  return timelineCache.get(match.run_id)[match.match_id] ?? [];
}

function flowChart(match, events) {
  const [width, left, right] = [880, 64, 16];
  const end = Math.max(match.duration_sec, ...events.map(([t]) => t));
  const x = (t) => left + (t / end) * (width - left - right);
  const lanes = { ours: { y: 58, color: IBIS, name: 'ibis' }, theirs: { y: 118, color: TIGERS, name: 'TIGERs' } };
  const text = (attrs, value) => {
    const node = svg('text', attrs);
    node.textContent = value;
    return node;
  };
  const chart = svg('svg', { class: 'mt-flow', viewBox: `0 0 ${width} 180`, role: 'img', 'aria-label': `${scoreText(match)} の試合の流れ` });
  for (let t = 0; t <= end; t += 120) {
    chart.append(svg('line', { x1: x(t), x2: x(t), y1: 28, y2: 148, stroke: '#e4e8ec' }),
      text({ x: x(t), y: 166, 'text-anchor': 'middle' }, `${t / 60}分`));
  }
  for (const lane of Object.values(lanes)) {
    chart.append(svg('line', { x1: left, x2: width - right, y1: lane.y, y2: lane.y, stroke: '#d0d7de' }),
      text({ x: 0, y: lane.y + 4 }, lane.name));
  }

  const score = { ours: 0, theirs: 0 };
  const goals = [];
  for (const [t, team, event] of events) {
    const lane = lanes[team];
    if (!lane) continue;
    const at = x(t);
    let name = EVENT_NAMES[event] ?? event;
    let mark;
    if (event === 'GOAL') {
      score[team] += 1;
      name = `ゴール ${score.ours} - ${score.theirs}`;
      mark = svg('circle', { cx: at, cy: lane.y, r: 9, fill: lane.color, stroke: '#fff', 'stroke-width': 2 });
      goals.push(text({ class: 'mt-flow-score', x: at, y: team === 'ours' ? lane.y - 16 : lane.y + 26, 'text-anchor': 'middle' }, `${score.ours}-${score.theirs}`));
    } else if (event in PENALTY_NAMES) {
      mark = svg('rect', { x: at - 4, y: lane.y - 7, width: 8, height: 14, rx: 1.5, fill: '#f2cc60', stroke: '#7d4e00' });
    } else {
      mark = svg('line', { x1: at, x2: at, y1: lane.y - 5, y2: lane.y + 5, stroke: '#6e7781', 'stroke-width': 2 });
    }
    const title = svg('title');
    title.textContent = `${clock(t)} ${lane.name} ${name}`;
    mark.append(title);
    // ゴールが、ほかの印に隠れないように最後に描く
    if (event === 'GOAL') goals.push(mark);
    else chart.append(mark);
  }
  chart.append(...goals);
  return chart;
}

function eventRows(events) {
  const score = { ours: 0, theirs: 0 };
  return events.map(([t, team, event]) => {
    if (event === 'GOAL') score[team] += 1;
    return [clock(t), team === 'ours' ? 'ibis' : 'TIGERs',
      event === 'GOAL' ? `ゴール（${score.ours} - ${score.theirs}）` : EVENT_NAMES[event] ?? event];
  });
}

async function openMatch(match) {
  openedMatch = match;
  const dialog = byId('match-dialog');
  const body = byId('dialog-body');
  byId('dialog-title').textContent = `ibis ${scoreText(match)} TIGERs（${OUTCOMES[outcomeOf(match)].label}）`;
  const status = el('p', { role: 'status' });
  body.replaceChildren(
    el('p', { class: 'mt-note' },
      `${timeOf(match)}・${labelOf(match)}・${match.sha || '版は不明'}・実時間${clock(match.duration_sec)}　`,
      el('a', { href: runUrl(match.run_id), target: '_blank', rel: 'noopener' },
        `run #${match.run_id}${match.match_id ? ` の ${match.match_id}` : ''}`)),
    status);
  if (!dialog.open) dialog.showModal();

  if (!match.has_timeline) {
    status.textContent = 'この試合には時系列の記録がありません（記録は 2026/12/27 以降の対戦CIから）。';
    return;
  }
  status.textContent = '試合の流れを読み込んでいます…';
  try {
    const events = await loadTimeline(match);
    if (openedMatch !== match) return; // 読み込み中に別の試合を開いた
    status.replaceWith(
      el('div', { class: 'mt-scroll' }, flowChart(match, events)),
      legend([[IBIS, '丸: ibis のゴール'], [TIGERS, '丸: TIGERs のゴール'], ['#f2cc60', '反則・カードの累積'], ['#6e7781', 'その他の反則など']]),
      el('details', { class: 'mt-details' }, el('summary', {}, `すべての出来事（${events.length}件）`),
        el('div', { class: 'mt-scroll' }, table(['時刻', 'チーム', '出来事'], eventRows(events)))));
  } catch (err) {
    console.error('試合の流れの読み込みに失敗:', err);
    if (openedMatch === match) status.textContent = '試合の流れを読み込めませんでした。';
  }
}

byId('dialog-close').addEventListener('click', () => byId('match-dialog').close());
byId('match-dialog').addEventListener('click', (e) => {
  if (e.target === e.currentTarget) e.currentTarget.close(); // 背景を押したら閉じる
});

// ---------------------------------------------------------------- 読み込み

async function main() {
  const res = await fetch('match_data.json');
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  const data = await res.json();
  if (!Array.isArray(data.matches) || !Array.isArray(data.experiments)) throw new Error('データの形式が違います');
  if (!data.matches.length) {
    byId('load-status').textContent = '対戦データがまだありません。';
    return;
  }
  const long = data.matches.filter((m) => !m.is_short);
  const context = { ...data, long, regular: long.filter((m) => m.is_develop) };

  byId('load-status').hidden = true;
  byId('match-content').hidden = false;
  byId('scope-note').textContent =
    `集計の対象は ${timeOf({ date: data.valid_since })} 以降の${data.matches.length}試合です。`
    + 'それより前は、TIGERs 側が crane の機体にも指令を送る不具合があったため除いています（crane #1666 で修正）。'
    + `データの更新: ${timeOf({ date: data.generated_at })}（日本時間）`;
  for (const render of [renderNow, renderTrend, renderExperiments, renderRecords, renderGoalTimes, renderDuel, renderTable]) {
    render(context);
  }
}

main().catch((err) => {
  console.error('データの読み込みに失敗しました:', err);
  const status = byId('load-status');
  status.hidden = false;
  status.classList.add('is-error');
  status.textContent = '対戦データを読み込めませんでした。時間をおいて再読み込みしてください。';
});
