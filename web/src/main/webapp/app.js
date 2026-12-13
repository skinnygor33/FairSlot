// FairSlot browser client: search card with a day strip, slots shown as fare rows, holds
// with countdown, waitlist, live offers over WebSocket, group (bundle) bookings and the
// weekly quota.
'use strict';

const $ = (id) => document.getElementById(id);
const HOUR = 3600000;
const DAYS_SHOWN = 7;
const LOCALE = 'en-GB';   // the UI is in English: dates too, whatever the browser's language

const state = {
    user: null,
    resources: [],
    slots: [],
    offers: new Map(),        // offerId -> {resource_id, slot_start, expires_at}
    ws: null,
    wsRetry: 1000,
    refreshTimer: null,
    historyTimer: null,
};

const MESSAGES = {
    slot_taken: 'Someone else got this slot first.',
    quota_exceeded: 'That would go over your weekly quota.',
    hold_expired: 'Your hold expired before you confirmed it.',
    offer_expired: 'The offer expired.',
    already_waiting: 'You are already on the waitlist for this slot.',
    slot_free: 'The slot is free now: book it directly.',
    too_early: 'Check-in opens 15 minutes before the start.',
    too_late: 'The check-in window has closed.',
    not_holder: 'That is not yours.',
    unavailable: 'The booking service is not answering. Try again in a moment.',
    no_majority: 'The booking service is recovering from a failure. Try again in a moment.',
    participant_unavailable: 'Part of the booking service is not answering. Nothing was booked: try again in a moment.',
    coordinator_failure: 'The booking service is recovering from a failure. Try again in a moment.',
    bad_credentials: 'Wrong username or password.',
};

// ------------------------------------------------------------------ HTTP

function newKey() {
    // crypto.randomUUID() needs HTTPS; getRandomValues also works over plain HTTP on the VMs.
    return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('');
}

async function api(method, path, body) {
    const opts = { method, headers: {} };
    if (body !== undefined) {
        opts.headers['Content-Type'] = 'application/json';
        opts.body = JSON.stringify(body);
    }
    if (method !== 'GET') {
        opts.headers['Idempotency-Key'] = newKey();
    }
    const resp = await fetch('api' + path, opts);
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
        const err = new Error(MESSAGES[data.error] || data.message || resp.statusText);
        err.code = data.error;
        err.status = resp.status;
        throw err;
    }
    return data;
}

// ------------------------------------------------------------------ helpers

function el(tag, className, text) {
    const e = document.createElement(tag);
    if (className) e.className = className;
    if (text !== undefined) e.textContent = text;
    return e;
}

function log(text, isError = false) {
    const li = el('li', isError ? 'error' : '');
    const body = el('div');
    body.append(el('span', 'msg', text),
        el('span', 'when', new Date().toLocaleTimeString(LOCALE, { hour: '2-digit', minute: '2-digit', second: '2-digit' })));
    li.append(body);
    $('log').prepend(li);
    while ($('log').children.length > 10) $('log').lastChild.remove();
    $('log-empty').hidden = true;
}

function hour(ms) {
    return new Date(ms).toLocaleTimeString(LOCALE, { hour: '2-digit', minute: '2-digit' });
}

function dayLabel(ms) {
    return new Date(ms).toLocaleDateString(LOCALE, { weekday: 'short', day: 'numeric', month: 'short' });
}

function longDay(isoDate) {
    return new Date(`${isoDate}T12:00`).toLocaleDateString(LOCALE, { weekday: 'long', day: 'numeric', month: 'long' });
}

/** yyyy-mm-dd in local time (toISOString would give the UTC date). */
function isoDay(d) {
    return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

function left(expiresAt) {
    const s = Math.max(0, Math.round((expiresAt - Date.now()) / 1000));
    return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;
}

function resourceName(id) {
    const r = state.resources.find((x) => x.id === id);
    return r ? r.name : id;
}

function button(label, onClick, primary = false) {
    const b = el('button', primary ? 'primary' : '', label);
    b.type = 'button';
    b.addEventListener('click', (ev) => {
        ev.stopPropagation();
        onClick();
    });
    return b;
}

function countdown(expiresAt, prefix) {
    const span = el('span', 'state');
    span.dataset.expires = expiresAt;
    span.dataset.prefix = prefix;
    span.textContent = `${prefix} ${left(expiresAt)}`;
    return span;
}

/** Runs an action, logs its outcome and refreshes the view. */
async function run(action, okText) {
    try {
        await action();
        if (okText) log(okText);
    } catch (e) {
        log(e.message, true);
    }
    await refresh();
}

// ------------------------------------------------------------------ views

async function showLoggedIn(user) {
    state.user = user;
    $('login-view').hidden = true;
    $('search').hidden = false;
    $('book-view').hidden = false;
    $('who').hidden = false;
    $('user-name').textContent = user;

    state.resources = await api('GET', '/resources');
    const rooms = state.resources.filter((r) => r.kind === 'room');
    const equipment = state.resources.filter((r) => r.kind !== 'room');
    const group = (label, list) => {
        const g = document.createElement('optgroup');
        g.label = label;
        g.append(...list.map((r) => new Option(r.name, r.id)));
        return g;
    };
    const keep = $('resource').value;
    $('resource').replaceChildren(group('Rooms', rooms), group('Equipment', equipment));
    if (keep) $('resource').value = keep;
    const form = $('bundle-form');
    form.room.replaceChildren(...rooms.map((r) => new Option(r.name, r.id)));
    form.equipment.replaceChildren(...equipment.map((r) => new Option(r.name, r.id)));
    form.hour.replaceChildren(...Array.from({ length: 13 }, (_, i) => new Option(`${String(8 + i).padStart(2, '0')}:00`, 8 + i)));
    const today = isoDay(new Date());
    if (!$('date').value) $('date').value = today;
    if (!form.date.value) form.date.value = today;

    connectWs();
    refreshHistory();
    await refresh();
}

function showLoggedOut() {
    state.user = null;
    state.offers.clear();
    clearTimeout(state.historyTimer);
    $('history').replaceChildren();
    $('history-view').hidden = true;
    if (state.ws) state.ws.close();
    $('login-view').hidden = false;
    $('search').hidden = true;
    $('book-view').hidden = true;
    $('who').hidden = true;
}

async function refresh() {
    const resource = $('resource').value;
    const date = $('date').value;
    renderDays();
    if (!state.user || !resource || !date) return;
    try {
        const [day, quota] = await Promise.all([
            api('GET', `/resources/${encodeURIComponent(resource)}/availability?date=${date}`),
            api('GET', '/quota'),
        ]);
        state.slots = day.slots;
        for (const s of day.slots) {
            if (s.offer_id) state.offers.set(s.offer_id, { resource_id: resource, slot_start: s.start, expires_at: s.expires_at });
        }
        renderQuota(quota);
        renderSlots(resource, date);
        renderOffers();
        refreshHistorySoon();
    } catch (e) {
        if (e.status === 401) showLoggedOut();
        else log(e.message, true);
    }
}

/** Coalesces bursts of live events into one refresh. */
function refreshSoon() {
    clearTimeout(state.refreshTimer);
    state.refreshTimer = setTimeout(refresh, 150);
}

const STATUS = { booked: 'Booked', checked_in: 'Checked in', cancelled: 'Cancelled', no_show: 'Missed' };

/** The user's bookings in every room and day. SQL history follows the back-end by about a second. */
async function refreshHistory() {
    if (!state.user) return;
    try {
        const { bookings } = await api('GET', '/history');
        $('history').replaceChildren(...bookings.slice(0, 8).map((b) => {
            const li = el('li', b.status);
            const text = el('div');
            text.append(el('span', 'msg', resourceName(b.resource_id)),
                el('span', 'when', `${dayLabel(b.slot_start)}, ${hour(b.slot_start)} · ${STATUS[b.status] || b.status}`));
            li.append(text);
            return li;
        }));
        $('history-view').hidden = bookings.length === 0;
    } catch (e) {
        // secondary information: the calendar already reports errors
    }
}

function refreshHistorySoon() {
    clearTimeout(state.historyTimer);
    state.historyTimer = setTimeout(refreshHistory, 1500);
}

function renderQuota(q) {
    $('quota').title = q.no_shows > 0
        ? `Hours booked this week. Missed check-ins in the last 4 weeks: ${q.no_shows} (from the second one on, each lowers the limit)`
        : 'Hours booked this week';
    $('quota-text').textContent = `${q.used_hours} of ${q.limit_hours} h`;
    $('quota-fill').style.width = `${Math.min(100, (100 * q.used_hours) / q.limit_hours)}%`;
    $('quota-fill').classList.toggle('full', q.used_hours >= q.limit_hours);
}

/** The strip of the next days, like a fare calendar. */
function renderDays() {
    const selected = $('date').value;
    const start = new Date();
    start.setHours(12, 0, 0, 0);
    const buttons = [];
    for (let i = 0; i < DAYS_SHOWN; i++) {
        const d = new Date(start.getTime() + i * 24 * HOUR);
        const iso = isoDay(d);
        const b = el('button');
        b.type = 'button';
        b.setAttribute('aria-pressed', String(iso === selected));
        b.append(el('small', '', i === 0 ? 'Today' : d.toLocaleDateString(LOCALE, { weekday: 'short' })),
            el('strong', '', String(d.getDate())),
            el('small', '', d.toLocaleDateString(LOCALE, { month: 'short' })));
        b.addEventListener('click', () => {
            $('date').value = iso;
            refresh();
        });
        buttons.push(b);
    }
    $('days').replaceChildren(...buttons);
}

function renderSlots(resource, date) {
    const now = Date.now();
    const free = state.slots.filter((s) => s.state === 'free' && s.start + HOUR > now).length;
    const mine = state.slots.filter((s) => s.state === 'mine').length;
    $('results-title').textContent = resourceName(resource);
    $('results-sub').textContent = `${longDay(date)} · ${free} of ${state.slots.length} hours free`
        + (mine ? ` · ${mine} yours` : '');
    if (state.slots.length === 0) {
        $('slots').replaceChildren(el('div', 'empty', 'No bookable hours on this day.'));
        return;
    }
    // Hours that already ended (and are not yours) fold into one line, like departed flights.
    const over = (s) => s.state !== 'mine' && s.start + HOUR <= now;
    const past = state.slots.filter(over);
    const rows = state.slots.filter((s) => !over(s)).map((s) => renderSlot(resource, s));
    if (past.length) {
        const last = past[past.length - 1].start + HOUR;
        rows.unshift(el('p', 'past-note', past.length === state.slots.length
            ? 'Every hour of this day has ended.'
            : `${hour(past[0].start)} – ${hour(last)} has already ended.`));
    }
    $('slots').replaceChildren(...rows);
}

function route(s) {
    const r = el('div', 'route');
    r.append(el('span', 't', hour(s.start)), el('span', 'line'), el('span', 't', hour(s.start + HOUR)));
    return r;
}

function renderSlot(resource, s) {
    const div = el('div', 'slot');
    const info = el('div', 'info');
    const actions = el('div', 'actions');
    div.append(route(s), info, actions);

    if (s.state === 'free') {
        div.classList.add('free');
        info.append(el('span', 'chip', 'Free'), el('span', 'state', 'Hold it for 5 minutes, then confirm'));
        const hold = () => run(async () => {
            const h = await api('POST', '/holds', { resourceId: resource, slotStart: s.start });
            log(`Held ${resourceName(resource)} at ${hour(s.start)}. Confirm within ${left(h.expires_at)}.`);
        });
        actions.append(button('Hold', hold, true));
        div.addEventListener('click', hold);
    } else if (s.state !== 'mine') {
        div.classList.add(s.state);
        info.append(el('span', 'chip', s.state === 'held' ? 'On hold' : 'Booked'),
            el('span', 'state', 'You can wait for it to free up'));
        const join = () => run(async () => {
            const w = await api('POST', '/waitlist', { resourceId: resource, slotStart: s.start });
            log(`You are number ${w.position} on the waitlist for ${hour(s.start)}. We will notify you here.`);
        });
        actions.append(button('Join waitlist', join));
        div.addEventListener('click', join);
    } else if (s.hold_id) {
        div.classList.add('mine');
        info.append(el('span', 'chip', 'Held by you'),
            s.expires_at ? countdown(s.expires_at, 'Confirm within') : el('span', 'state', 'Confirm to book it'));
        actions.append(
            button('Release', () => run(() => api('DELETE', `/holds/${s.hold_id}`), 'Hold released.')),
            button('Confirm', () => run(() => api('POST', `/holds/${s.hold_id}/confirm`), 'Booked.'), true));
    } else if (s.booking_id) {
        div.classList.add('mine');
        info.append(el('span', 'chip', 'Booked by you'),
            el('span', 'state', 'Check in from 15 min before to 15 min after the start'));
        actions.append(
            button('Cancel', () => run(() => api('POST', `/bookings/${s.booking_id}/cancel`), 'Booking cancelled.')),
            button('Check in', () => run(() => api('POST', `/bookings/${s.booking_id}/check-in`), 'Checked in.'), true));
    } else if (s.offer_id) {
        div.classList.add('offer');
        info.append(el('span', 'chip', 'Offered to you'), countdown(s.expires_at, 'Accept within'));
        actions.append(button('Decline', () => declineOffer(s.offer_id)), button('Accept', () => acceptOffer(s.offer_id), true));
    }
    return div;
}

function renderOffers() {
    const now = Date.now();
    for (const [id, o] of state.offers) {
        if (o.expires_at && o.expires_at < now) state.offers.delete(id);
    }
    $('offers').replaceChildren(...[...state.offers.entries()].map(([id, o]) => {
        const card = el('div', 'offer-card');
        const text = el('div');
        text.append(el('strong', '', `A slot opened up: ${resourceName(o.resource_id)}`),
            el('span', '', `${dayLabel(o.slot_start)}, ${hour(o.slot_start)} – ${hour(o.slot_start + HOUR)} · `),
            countdown(o.expires_at, 'accept within'));
        const actions = el('div', 'actions');
        actions.append(button('Decline', () => declineOffer(id)), button('Accept', () => acceptOffer(id), true));
        card.append(el('span', 'badge', '!'), text, actions);
        return card;
    }));
}

async function acceptOffer(id) {
    await run(async () => {
        try {
            await api('POST', `/offers/${id}/accept`);
        } finally {
            state.offers.delete(id);
        }
    }, 'Offer accepted: the slot is booked.');
}

async function declineOffer(id) {
    await run(async () => {
        try {
            await api('POST', `/offers/${id}/decline`);
        } finally {
            state.offers.delete(id);
        }
    }, 'Offer declined: it passes to the next person.');
}

// ------------------------------------------------------------------ live updates

function connectWs() {
    if (!state.user || (state.ws && state.ws.readyState <= WebSocket.OPEN)) return;
    const url = new URL('ws', location.href);
    url.protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(url);
    state.ws = ws;
    ws.onopen = () => { state.wsRetry = 1000; };
    ws.onmessage = (ev) => onEvent(JSON.parse(ev.data));
    ws.onclose = () => {
        $('live').className = 'live off';
        if (state.ws === ws && state.user) {
            setTimeout(connectWs, state.wsRetry);
            state.wsRetry = Math.min(state.wsRetry * 2, 15000);
        }
    };
}

function onEvent(e) {
    const current = $('resource').value;
    switch (e.type) {
        case 'hello':
            $('live').className = 'live on';
            break;
        case 'slot_taken':
        case 'slot_freed':
            if (e.resource_id === current) refreshSoon();
            break;
        case 'offer':
            state.offers.set(e.offer_id, e);
            log(`A slot opened up for you: ${resourceName(e.resource_id)} at ${hour(e.slot_start)}. Accept within ${left(e.expires_at)}.`);
            renderOffers();
            refreshSoon();
            break;
        case 'offer_expired':
            state.offers.delete(e.offer_id);
            log('Your offer expired and passed to the next person.', true);
            renderOffers();
            refreshSoon();
            break;
        case 'hold_expiring':
            log(`Your hold expires in ${left(e.expires_at)}: confirm it now.`, true);
            break;
        case 'hold_expired':
            log('Your hold expired and the slot was released.', true);
            refreshSoon();
            break;
        case 'checkin_missed':
            log('You missed the check-in: the booking was released.', true);
            refreshSoon();
            break;
        default:
            break;
    }
}

// Countdowns tick every second; ping keeps idle proxies from closing the socket.
setInterval(() => {
    for (const c of document.querySelectorAll('[data-expires]')) {
        c.textContent = `${c.dataset.prefix} ${left(Number(c.dataset.expires))}`;
    }
}, 1000);
setInterval(() => {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) state.ws.send('ping');
}, 25000);

// ------------------------------------------------------------------ forms

function selectTab(bundle) {
    $('tab-single').setAttribute('aria-selected', String(!bundle));
    $('tab-bundle').setAttribute('aria-selected', String(bundle));
    $('panel-single').hidden = bundle;
    $('bundle-form').hidden = !bundle;
}
$('tab-single').addEventListener('click', () => selectTab(false));
$('tab-bundle').addEventListener('click', () => selectTab(true));

$('login-form').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const form = new FormData(ev.target);
    $('login-error').textContent = '';
    try {
        const r = await api('POST', '/auth/login', { username: form.get('username'), password: form.get('password') });
        ev.target.reset();
        await showLoggedIn(r.user);
    } catch (e) {
        $('login-error').textContent = e.status === 401 ? MESSAGES.bad_credentials : e.message;
    }
});

$('bundle-form').addEventListener('submit', (ev) => {
    ev.preventDefault();
    const f = ev.target;
    const start = new Date(`${f.date.value}T${String(f.hour.value).padStart(2, '0')}:00`).getTime();
    run(async () => {
        await api('POST', '/bookings/bundle', {
            items: [{ resourceId: f.room.value, slotStart: start }, { resourceId: f.equipment.value, slotStart: start }],
        });
        log(`Booked ${resourceName(f.room.value)} and ${resourceName(f.equipment.value)} on ${dayLabel(start)} at ${hour(start)}.`);
    });
});

$('logout').addEventListener('click', async () => {
    await api('POST', '/auth/logout').catch(() => {});
    showLoggedOut();
});

$('resource').addEventListener('change', refresh);
$('date').addEventListener('change', refresh);

api('GET', '/auth/me').then((r) => showLoggedIn(r.user)).catch(showLoggedOut);
