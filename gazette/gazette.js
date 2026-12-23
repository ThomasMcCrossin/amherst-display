(function () {
  'use strict';

  const TZ = 'America/Halifax';
  const PARAMS = new URLSearchParams(window.location.search);
  const NOW_OVERRIDE = PARAMS.get('now');

  function safeDataUrl(raw) {
    if (!raw) return 'data/edition.json';
    try {
      const parsed = new URL(raw, window.location.href);
      if (parsed.origin === window.location.origin && (parsed.protocol === 'http:' || parsed.protocol === 'https:')) {
        return parsed.href;
      }
    } catch {
      // Ignore malformed data override.
    }
    return 'data/edition.json';
  }

  function safeExternalHref(raw) {
    if (!raw) return null;
    try {
      const parsed = new URL(String(raw));
      if (parsed.protocol === 'https:') return parsed.href;
    } catch {
      // Reject invalid URLs.
    }
    return null;
  }

  function safeImageUrl(raw) {
    if (!raw) return null;
    try {
      const parsed = new URL(String(raw), window.location.href);
      if (parsed.protocol === 'https:') return parsed.href;
      if (parsed.protocol === 'http:' && parsed.origin === window.location.origin) return parsed.href;
    } catch {
      // Reject invalid or unsafe image URLs.
    }
    return null;
  }

  const DATA_URL = safeDataUrl(PARAMS.get('data'));

  const $ = (id) => document.getElementById(id);

  function nowDate() {
    if (NOW_OVERRIDE) {
      const parsed = Date.parse(NOW_OVERRIDE);
      if (Number.isFinite(parsed)) return new Date(parsed);
    }
    return new Date();
  }

  function has(v) {
    return v !== null && v !== undefined && v !== '' && !(typeof v === 'number' && Number.isNaN(v));
  }

  function setText(el, value) {
    if (!el) return;
    if (has(value)) {
      el.textContent = String(value);
      el.hidden = false;
    } else {
      el.textContent = '';
      el.hidden = true;
    }
  }

  function setImage(imgEl, url, altText, containerEl) {
    if (!imgEl) return;
    const safeUrl = safeImageUrl(url);
    if (safeUrl) {
      imgEl.src = safeUrl;
      imgEl.alt = altText || '';
      imgEl.hidden = false;
      if (containerEl) containerEl.hidden = false;
      imgEl.onerror = () => {
        imgEl.hidden = true;
        if (containerEl) containerEl.hidden = true;
      };
    } else {
      imgEl.removeAttribute('src');
      imgEl.hidden = true;
      if (containerEl) containerEl.hidden = true;
    }
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (has(text)) node.textContent = String(text);
    return node;
  }

  function dateParts(d) {
    const out = {};
    new Intl.DateTimeFormat('en-US', {
      timeZone: TZ,
      weekday: 'short',
      month: 'short',
      day: 'numeric',
      year: 'numeric',
    })
      .formatToParts(d)
      .forEach((p) => {
        out[p.type] = p.value;
      });
    return out;
  }

  function fmtDate(d) {
    const p = dateParts(d);
    return `${p.weekday} ${p.month} ${p.day}`;
  }

  function fmtMonthDay(ymd) {
    if (!ymd || ymd.length < 10) return '';
    const d = new Date(`${ymd}T12:00:00Z`);
    return new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', month: 'short', day: 'numeric' }).format(d);
  }

  function fmtTime(d) {
    return new Intl.DateTimeFormat('en-CA', {
      timeZone: TZ,
      hour: 'numeric',
      minute: '2-digit',
      hour12: true,
    })
      .format(d)
      .replace(/\s?[ap]\.?m\.?/i, (m) => ` ${/a/i.test(m) ? 'AM' : 'PM'}`)
      .replace(/\u202f/g, ' ');
  }

  function fmtStamp(iso) {
    if (!iso) return '';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '';
    return `${fmtDate(d)} · ${fmtTime(d)} Atlantic`;
  }

  function dayNumber(d) {
    const p = dateParts(d);
    return Date.UTC(Number(p.year), new Date(`${p.month} 1, 2000`).getMonth(), Number(p.day)) / 864e5;
  }

  function activeStorylines(storylines, nowMs) {
    return (storylines || []).filter((item) => {
      if (!item.valid_until) return true;
      const exp = Date.parse(item.valid_until);
      return Number.isNaN(exp) || exp > nowMs;
    });
  }

  function renderMasthead(ed) {
    const meta = ed.edition || {};
    const bits = [];
    if (has(meta.number) && meta.number > 0) bits.push(`Edition No. ${meta.number}`);
    if (meta.season) bits.push(`${meta.season} MHL Season`);
    setText($('meta-edition'), bits.join(' · ') || 'Amherst Ramblers · MHL');
    setText($('meta-dateline'), meta.dateline || 'Amherst, N.S.');

    const pub = meta.published_for_game;
    if (pub) {
      setText($('meta-updated'), `Updated after ${fmtMonthDay(pub.date)} vs ${pub.opponent_abbr || pub.opponent}`);
    } else if (ed.source_generated_at) {
      setText($('meta-updated'), `Snapshot ${fmtStamp(ed.source_generated_at)}`);
    }

    setImage($('mast-logo'), ed.team?.logo_url, ed.team?.name || 'Amherst Ramblers', $('mast-crest'));

    const rec = ed.standings?.team_numbers?.find((n) => n.label === 'Overall Record');
    if (rec?.value) {
      setText($('mast-record-val'), rec.value);
      setText($('mast-record-lbl'), rec.badge ? `${rec.badge} · Record` : 'Season Record');
      $('mast-record').hidden = false;
    }
  }

  function renderLead(ed) {
    const lead = ed.lead;
    if (!lead) return;
    setText($('lead-kicker'), lead.kicker);
    setText($('lead-headline'), lead.headline);
    setText($('lead-deck'), lead.deck);
    setText($('lead-note'), lead.note);

    const feature = $('lead-feature');
    const hero = lead.hero;
    if (hero) {
      const media = $('lead-hero-media');
      media.classList.toggle('is-logo', hero.kind === 'logo');
      setImage($('lead-hero-img'), hero.image_url, hero.title || '', media);
      setText($('lead-hero-kicker'), hero.kicker);
      setText($('lead-hero-title'), hero.title);
      setText($('lead-hero-sub'), hero.subtitle);
    } else {
      $('lead-hero').hidden = true;
    }

    const statsEl = $('lead-stats');
    statsEl.textContent = '';
    const stats = lead.stats || [];
    for (const s of stats) {
      if (!has(s?.value)) continue;
      const box = el('div', 'stat-item');
      box.append(el('dt', 'stat-lbl', s.label), el('dd', 'stat-val num', s.value));
      statsEl.appendChild(box);
    }
    statsEl.hidden = statsEl.children.length === 0;
    feature.hidden = $('lead-hero').hidden && statsEl.hidden;

    const lg = ed.last_game;
    const recap = $('recap-details');
    if (lg && ((lg.scorers && lg.scorers.length) || (lg.three_stars && lg.three_stars.length))) {
      const scoringList = $('scoring-list');
      scoringList.textContent = '';
      if (lg.scorers?.length) {
        for (const g of lg.scorers) {
          const li = el('li', 'scoring-row');
          li.appendChild(el('span', 'scoring-time num', `${g.period} · ${g.time}`));
          const body = el('div', 'scoring-text');
          body.appendChild(el('strong', '', g.scorer));
          if (g.pp) body.appendChild(el('span', 'goal-tag', 'PP'));
          if (g.sh) body.appendChild(el('span', 'goal-tag', 'SH'));
          if (g.en) body.appendChild(el('span', 'goal-tag', 'EN'));
          if (g.gwg) body.appendChild(el('span', 'goal-tag', 'GWG'));
          if (g.assists?.length) {
            body.appendChild(el('span', 'scoring-assists', `Assists: ${g.assists.join(', ')}`));
          } else {
            body.appendChild(el('span', 'scoring-assists', 'Unassisted'));
          }
          li.appendChild(body);
          scoringList.appendChild(li);
        }
      } else {
        scoringList.appendChild(el('li', 'editorial-note', 'No Ramblers goals recorded on the game sheet.'));
      }

      const starsList = $('stars-list');
      starsList.textContent = '';
      for (const s of lg.three_stars || []) {
        const li = el('li', 'star-row');
        li.appendChild(el('span', 'star-badge num', s.star));
        const info = el('div', 'star-info');
        info.appendChild(el('span', 'star-name', `${s.name}${s.team ? ` (${s.team})` : ''}`));
        if (has(s.line)) info.appendChild(el('span', 'star-line', s.line));
        li.appendChild(info);
        starsList.appendChild(li);
      }
      recap.hidden = false;
    } else {
      recap.hidden = true;
    }
  }

  function renderNextGame(ed, now) {
    const g = ed.next_game;
    const card = $('next-game-card');
    if (!g || /\bfinal\b/i.test(String(g.status || ''))) {
      card.hidden = true;
      return;
    }
    card.hidden = false;
    const d = new Date(g.start_iso);
    const validDate = !Number.isNaN(d.getTime());
    const diff = validDate ? dayNumber(d) - dayNumber(now) : null;
    const pastWindow = validDate && now.getTime() > d.getTime() + 3 * 3600e3;
    const isGameDay = diff === 0 && !pastWindow;
    const isTomorrow = diff === 1;

    $('next-pill').hidden = !isGameDay;
    setText($('next-kicker'), isGameDay ? 'Tonight on the Ice' : isTomorrow ? 'Next Up · Tomorrow' : 'Next Up');
    setText($('next-headline'), g.headline);

    const whenBits = [];
    if (validDate) whenBits.push(`${fmtDate(d)} · ${fmtTime(d)}`);
    if (g.venue) whenBits.push(g.venue);
    setText($('next-when'), whenBits.join(' · '));

    setImage($('next-logo-me'), ed.team?.logo_url, ed.team?.name || 'Amherst Ramblers');
    setText($('next-abbr-me'), ed.team?.abbr || 'AMH');
    setImage($('next-logo-opp'), g.opponent?.logo_url, g.opponent?.name || 'Opponent');
    setText($('next-abbr-opp'), g.opponent?.abbr || 'OPP');
    setText($('next-vs'), g.home ? 'VS' : 'AT');

    const facts = $('next-facts');
    facts.textContent = '';
    const factRows = [
      g.opponent?.record ? [`${g.opponent.abbr || 'Opp'} Record`, g.opponent.record] : null,
      g.h2h_summary ? ['Season Series', g.h2h_summary] : null,
      has(g.opponent?.pp_pct) ? ['Opp Power Play', `${g.opponent.pp_pct.toFixed(1)}%`] : null,
      g.opponent?.top_scorer
        ? ['Watch For', `${g.opponent.top_scorer.name} (${g.opponent.top_scorer.pts} pts)`]
        : null,
    ].filter(Boolean);

    for (const [label, value] of factRows) {
      const wrap = el('div', 'rail-fact');
      wrap.append(el('dt', '', label), el('dd', '', value));
      facts.appendChild(wrap);
    }
    facts.hidden = facts.children.length === 0;

    setText($('next-starters-line'), g.starters_label || 'Starter TBA');
    if (g.opponent_goalie_history?.entries?.length) {
      const summary = g.opponent_goalie_history.entries
        .map((e) => `${e.name} (${e.starts})`)
        .join(', ');
      setText($('next-opp-goalie-history'), `${g.opponent_goalie_history.label}: ${summary}.`);
    } else {
      $('next-opp-goalie-history').hidden = true;
    }

    const actions = $('next-actions');
    const tickets = $('next-tickets');
    const flo = $('next-flo');
    const ticketsHref = safeExternalHref(g.tickets_url);
    const floHref = safeExternalHref(g.flo_url);
    if (ticketsHref) {
      tickets.href = ticketsHref;
      tickets.hidden = false;
    } else {
      tickets.removeAttribute('href');
      tickets.hidden = true;
    }
    if (floHref) {
      flo.href = floHref;
      flo.hidden = false;
    } else {
      flo.removeAttribute('href');
      flo.hidden = true;
    }
    actions.hidden = tickets.hidden && flo.hidden;
  }

  function renderTopStoryRail(stories) {
    const rail = $('top-story-rail');
    const top = stories[0];
    if (!top) {
      rail.hidden = true;
      return;
    }
    rail.hidden = false;
    setText($('rail-story-kicker'), `${top.kind || 'Notebook'} · Top Brief`);
    setText($('rail-story-hl'), top.headline);
    setText($('rail-story-deck'), top.detail);
    const statWrap = $('rail-story-stat');
    if (top.stat && has(top.stat.value)) {
      setText($('rail-story-val'), top.stat.value);
      setText($('rail-story-lbl'), top.stat.label || '');
      statWrap.hidden = false;
    } else {
      statWrap.hidden = true;
    }
  }

  function renderStorylines(stories, activeFilter) {
    const grid = $('story-grid');
    const countEl = $('story-count');
    const filtered = activeFilter === 'all'
      ? stories
      : stories.filter((s) => s.category === activeFilter);

    grid.textContent = '';
    setText(
      countEl,
      filtered.length === 1 ? '1 active storyline' : `${filtered.length} active storylines`
    );

    if (!filtered.length) {
      grid.appendChild(el('p', 'editorial-note', 'No active notes in this section for this edition.'));
      return;
    }

    for (const item of filtered) {
      const card = el('article', `story-card priority-${item.priority || 3}`);
      const top = el('div', 'story-card-top');
      top.appendChild(el('span', 'story-kind', item.kind || 'story'));
      if (item.confidence) {
        top.appendChild(el('span', 'story-conf', item.confidence === 'derived' ? 'Derived stat' : 'Game fact'));
      }
      card.appendChild(top);
      card.appendChild(el('h3', 'story-hl', item.headline));
      card.appendChild(el('p', 'story-detail', item.detail));

      const hasStat = item.stat && has(item.stat.value);
      const hasPhoto = Boolean(item.headshot_url);
      if (hasStat || hasPhoto) {
        const foot = el('div', 'story-foot');
        if (hasStat) {
          const statBox = el('div', 'story-stat');
          statBox.append(el('strong', 'num', item.stat.value), el('span', '', item.stat.label || ''));
          foot.appendChild(statBox);
        }
        if (hasPhoto) {
          const av = el('div', 'story-avatar');
          const img = document.createElement('img');
          img.width = 48;
          img.height = 48;
          setImage(img, item.headshot_url, item.headline, av);
          av.appendChild(img);
          foot.appendChild(av);
        }
        card.appendChild(foot);
      }
      grid.appendChild(card);
    }
  }

  function renderLeadersAndCrease(ed) {
    if (ed.edition?.season) {
      setText($('leaders-season-kicker'), `${ed.edition.season.replace('-', '–')} Season`);
    }
    const leaders = ed.leaders || {};
    const sp = leaders.spotlight;
    const spCard = $('leader-spotlight');
    if (sp) {
      spCard.hidden = false;
      setImage($('spotlight-img'), sp.headshot_url, sp.name, $('spotlight-photo'));
      setText($('spotlight-name'), `${sp.name}${has(sp.number) ? ` #${sp.number}` : ''}`);
      const metaBits = [sp.pos_label, sp.hometown, has(sp.gp) ? `${sp.gp} GP` : null].filter(Boolean);
      setText($('spotlight-meta'), metaBits.join(' · '));
      setText($('spotlight-rank'), sp.notable_rank_line);

      const st = $('spotlight-stats');
      st.textContent = '';
      for (const [k, v] of [['PTS', sp.pts], ['G', sp.g], ['A', sp.a]]) {
        const box = el('div');
        box.append(el('dt', '', k), el('dd', 'num', v));
        st.appendChild(box);
      }
    } else {
      spCard.hidden = true;
    }

    const tbody = $('skaters-table').tBodies[0];
    tbody.textContent = '';
    for (const s of leaders.skaters || []) {
      const tr = document.createElement('tr');
      tr.appendChild(el('td', 'col-num', has(s.number) ? s.number : '—'));

      const nameTd = el('td', 'col-text player-name-cell');
      nameTd.appendChild(document.createTextNode(s.name));
      if (s.rookie) nameTd.appendChild(el('span', 'rookie-tag', 'Rookie'));
      tr.appendChild(nameTd);

      tr.appendChild(el('td', '', s.pos || '—'));
      tr.appendChild(el('td', 'col-num', s.gp));
      tr.appendChild(el('td', 'col-num', s.g));
      tr.appendChild(el('td', 'col-num', s.a));
      tr.appendChild(el('td', 'col-num pts-cell', s.pts));
      tr.appendChild(el('td', 'col-num', has(s.ppg) ? s.ppg.toFixed(2) : '—'));
      tr.appendChild(el('td', 'col-text', s.last5_line || '—'));
      tbody.appendChild(tr);
    }

    // Crease Watch (facts only)
    const cw = ed.crease_watch || {};
    setText($('crease-disclaimer'), cw.disclaimer);
    const gStack = $('goalie-stack');
    gStack.textContent = '';
    for (const g of cw.goalies || []) {
      const card = el('article', 'goalie-card');
      const top = el('div', 'goalie-top');
      const av = el('div', 'goalie-avatar');
      const img = document.createElement('img');
      img.width = 56;
      img.height = 56;
      setImage(img, g.headshot_url, g.name, av);
      av.appendChild(img);
      top.appendChild(av);

      const headCopy = el('div');
      headCopy.appendChild(el('span', 'goalie-name', `${g.name}${has(g.number) ? ` #${g.number}` : ''}`));
      headCopy.appendChild(el('span', 'goalie-rec num', `${g.w}\u2060–\u2060${g.l}\u2060–\u2060${g.otl} · ${g.gp} GP (${g.gs} GS)`));
      top.appendChild(headCopy);
      card.appendChild(top);

      const nums = el('dl', 'goalie-nums');
      const gStats = [
        ['SV%', has(g.sv_pct) ? g.sv_pct.toFixed(3).replace(/^0/, '') : '—'],
        ['GAA', has(g.gaa) ? g.gaa.toFixed(2) : '—'],
        ['SO', g.so ?? 0],
      ];
      for (const [lbl, val] of gStats) {
        const box = el('div');
        box.append(el('dt', '', lbl), el('dd', 'num', val));
        nums.appendChild(box);
      }
      card.appendChild(nums);

      if (g.recent_starts?.length) {
        const lines = g.recent_starts
          .slice(0, 3)
          .map((rs) => `${fmtMonthDay(rs.date)} ${rs.opp} (${rs.dec || 'ND'}${has(rs.sv) ? `, ${rs.sv}/${rs.sa}` : ''})`)
          .join(' · ');
        card.appendChild(el('p', 'goalie-starts', `Recent starts: ${lines}`));
      }
      gStack.appendChild(card);
    }

    // Milestones
    const msBlock = $('milestones-block');
    const msList = $('milestone-list');
    msList.textContent = '';
    if (leaders.milestones?.length) {
      msBlock.hidden = false;
      for (const m of leaders.milestones) {
        const li = el('li', 'milestone-item');
        li.appendChild(el('strong', '', `${m.name}${has(m.number) ? ` #${m.number}` : ''}`));
        li.appendChild(el('span', '', m.summary));
        msList.appendChild(li);
      }
    } else {
      msBlock.hidden = true;
    }
  }

  function renderStandings(ed) {
    const st = ed.standings;
    if (!st) return;
    setText($('standings-kicker'), `${st.division_name} · Standings`);
    setText($('standings-heading'), st.headline);
    setText($('playoff-note'), st.playoff_format);

    const tbody = $('standings-table').tBodies[0];
    tbody.textContent = '';
    for (const r of st.rows || []) {
      const tr = document.createElement('tr');
      if (r.is_ramblers) tr.classList.add('is-ramblers');
      if (r.rank === st.playoff_cutoff && st.rows.length > st.playoff_cutoff) {
        tr.classList.add('playoff-cut');
      }

      tr.appendChild(el('td', 'rk-cell', r.rank));

      const teamTd = el('td', 'col-text');
      const wrap = el('div', 'team-cell');
      if (r.logo_url) {
        const disc = el('span', 'mini-disc');
        const img = document.createElement('img');
        img.width = 24;
        img.height = 24;
        setImage(img, r.logo_url, '', disc);
        disc.appendChild(img);
        wrap.appendChild(disc);
      }
      wrap.appendChild(el('strong', '', r.team));
      teamTd.appendChild(wrap);
      tr.appendChild(teamTd);

      tr.appendChild(el('td', 'col-num', r.gp));
      tr.appendChild(el('td', 'col-num', r.w));
      tr.appendChild(el('td', 'col-num', r.l));
      tr.appendChild(el('td', 'col-num', r.ot));
      tr.appendChild(el('td', 'col-num', has(r.diff) ? (r.diff > 0 ? `+${r.diff}` : String(r.diff)) : '—'));
      tr.appendChild(el('td', 'col-num pts-cell', r.pts));
      tr.appendChild(el('td', '', r.last10 || '—'));
      tr.appendChild(el('td', '', r.streak || '—'));
      tbody.appendChild(tr);
    }

    const nums = $('team-numbers');
    nums.textContent = '';
    for (const item of st.team_numbers || []) {
      const tile = el('div', 'number-tile');
      tile.appendChild(el('dt', '', item.label));
      tile.appendChild(el('dd', 'num', item.value));
      if (item.badge) tile.appendChild(el('span', 'rank-pill', item.badge));
      nums.appendChild(tile);
    }
  }

  function renderSchedule(ed) {
    const recentList = $('recent-list');
    recentList.textContent = '';
    for (const r of ed.recent_form || []) {
      const li = el('li', 'result-row');
      li.appendChild(el('span', `res-chip ${r.result || ''}`, r.result || '—'));
      li.appendChild(el('span', 'row-date num', fmtMonthDay(r.date)));

      const opp = el('span', 'row-opp');
      opp.appendChild(el('small', '', r.home ? 'VS' : 'AT'));
      opp.appendChild(document.createTextNode(r.opponent?.short_name || r.opponent?.name || ''));
      li.appendChild(opp);

      const scoreStr = r.score
        ? `${r.score.for}\u2060–\u2060${r.score.against}${r.ot_so ? ` ${r.ot_so}` : ''}`
        : '—';
      li.appendChild(el('span', 'row-score num', scoreStr));
      recentList.appendChild(li);
    }

    const upList = $('upcoming-list');
    upList.textContent = '';
    if (!(ed.upcoming || []).length) {
      upList.appendChild(el('li', 'editorial-note', 'No upcoming games currently posted on the MHL schedule.'));
      return;
    }

    for (const g of ed.upcoming) {
      const d = new Date(g.start_iso);
      const li = el('li', 'upcoming-row');
      li.appendChild(el('span', 'row-date num', Number.isNaN(d.getTime()) ? 'TBA' : fmtDate(d)));

      const disc = el('span', 'mini-disc');
      const img = document.createElement('img');
      img.width = 24;
      img.height = 24;
      setImage(img, g.opponent?.logo_url, '', disc);
      disc.appendChild(img);
      li.appendChild(disc);

      const opp = el('span', 'row-opp');
      opp.appendChild(el('small', '', g.home ? 'VS' : 'AT'));
      opp.appendChild(document.createTextNode(g.opponent?.short_name || g.opponent?.name || ''));
      li.appendChild(opp);

      li.appendChild(el('span', 'row-time num', Number.isNaN(d.getTime()) ? 'TBA' : fmtTime(d)));
      upList.appendChild(li);
    }
  }

  function renderFooter(ed) {
    setText($('foot-copyright'), ed.copyright);
    const bits = [];
    if (has(ed.edition?.number) && ed.edition.number > 0) bits.push(`Edition No. ${ed.edition.number}`);
    if (ed.source_generated_at) bits.push(`Data snapshot ${fmtStamp(ed.source_generated_at)}`);
    setText($('foot-stamp'), bits.join(' · '));
  }

  function wireFilters(stories) {
    const buttons = Array.from(document.querySelectorAll('#story-filters .filter-chip'));
    let current = 'all';

    buttons.forEach((btn) => {
      btn.addEventListener('click', () => {
        current = btn.dataset.filter || 'all';
        buttons.forEach((b) => b.setAttribute('aria-pressed', String(b === btn)));
        renderStorylines(stories, current);
      });
    });

    renderStorylines(stories, current);
  }

  function showError(message) {
    const banner = $('status-banner');
    setText(banner, message);
    setText($('lead-headline'), 'Ramblers Gazette temporarily unavailable');
    setText($('lead-deck'), 'Could not load the latest edition data. Refresh the page to try again.');
  }

  async function init() {
    try {
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 15000);
      let ed;
      try {
        const res = await fetch(DATA_URL, { cache: 'no-cache', signal: controller.signal });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        ed = await res.json();
      } finally {
        clearTimeout(timeoutId);
      }
      const now = nowDate();
      const stories = activeStorylines(ed.storylines, now.getTime());

      if (ed.pending_final?.notice) {
        setText($('status-banner'), ed.pending_final.notice);
      } else {
        $('status-banner').hidden = true;
      }

      renderMasthead(ed);
      renderLead(ed);
      renderNextGame(ed, now);
      renderTopStoryRail(stories);
      wireFilters(stories);
      renderLeadersAndCrease(ed);
      renderStandings(ed);
      renderSchedule(ed);
      renderFooter(ed);
    } catch (err) {
      console.error('Gazette load failed:', err);
      showError('Unable to load the latest Ramblers Gazette edition right now.');
    }
  }

  init();
})();
