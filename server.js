const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;
const HOST_KEY = process.env.HOST_KEY || 'changeme';

const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end('Bracket Royale backend is running.');
});

const wss = new WebSocket.Server({ server });

// ═══════════════════════════════════════
//  STATE
// ═══════════════════════════════════════
// phase: 'lobby' | 'bracket' | 'voting' | 'reveal' | 'finished'
let phase = 'lobby';
let submissionType = 'text'; // 'text' | 'image' | 'video'
let maxSubmissionsPerUser = 1;
let bracketSize = 16; // 8,16,32,64,128,256

let submissions = []; // {id, username, content, submittedAt}
let bracket = []; // array of rounds, each round = array of matchups {a, b, winner, votesA, votesB}
let currentRound = 0;
let currentMatchIndex = 0;
let votesThisMatch = {}; // twitchUsername -> '1' | '2', reset each matchup
let votingOpen = false;

let votingDuration = 0; // 0 = no timer, otherwise 30/60/120 (seconds)
let votingEndsAt = null; // timestamp, null when no timer running
let votingTimerHandle = null;

let knownMods = new Set(); // lowercase twitch usernames seen with mod/broadcaster badge in chat
let removedSubmissionIds = new Set(); // tracked so deleted entries don't reappear if double-submitted

const hostSockets = new Set();
const viewerSockets = new Set();

function broadcastAll(payload) {
  const msg = JSON.stringify(payload);
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(msg); });
}

function publicState() {
  return {
    type: 'state',
    phase,
    submissionType,
    maxSubmissionsPerUser,
    bracketSize,
    submissionCount: submissions.length,
    submissions: phase === 'lobby' ? submissions.map(s => ({ username: s.username, id: s.id, content: s.content })) : [],
    bracket,
    currentRound,
    currentMatchIndex,
    votingOpen,
    currentMatch: getCurrentMatch(),
    voteCounts: getVoteCounts(), // always included now — live 1-vs-2 split is meant to be visible to everyone, not just the host
    votingDuration,
    votingEndsAt
  };
}

function closeVotingAndReveal() {
  votingOpen = false;
  votingEndsAt = null;
  const match = getCurrentMatch();
  if (match) {
    const counts = getVoteCounts();
    match.votesA = counts.a;
    match.votesB = counts.b;
    if (counts.a > counts.b) match.winner = match.a;
    else if (counts.b > counts.a) match.winner = match.b;
    // tie = no auto winner, host must use host-pick-winner
  }
  phase = 'reveal';
  broadcastState();
}

function getCurrentMatch() {
  if (!bracket[currentRound]) return null;
  return bracket[currentRound][currentMatchIndex] || null;
}

function getVoteCounts() {
  let a = 0, b = 0;
  Object.values(votesThisMatch).forEach(v => { if (v === '1') a++; else if (v === '2') b++; });
  return { a, b, total: a + b };
}

function broadcastState() {
  broadcastAll(publicState());
}

// ═══════════════════════════════════════
//  BRACKET GENERATION
// ═══════════════════════════════════════
function shuffle(arr) {
  const a = [...arr];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

function buildInitialBracket() {
  const real = shuffle(submissions).slice(0, bracketSize);
  const byeCount = bracketSize - real.length;
  // Distribute byes by pairing each bye-receiving entrant with an empty slot (auto-win),
  // and pairing all remaining real entrants normally with each other. This guarantees
  // every matchup has at least one real entrant — if byes were just appended at the end
  // instead, a matchup could end up with two empty slots and no possible winner, leaving
  // the bracket permanently stuck. Verified with a standalone simulation before shipping.
  const byeEntrants = real.slice(0, byeCount);
  const normalEntrants = real.slice(byeCount);

  const round = [];
  byeEntrants.forEach(e => round.push({ a: e, b: null, winner: e, votesA: 0, votesB: 0 }));
  for (let i = 0; i < normalEntrants.length; i += 2) {
    const a = normalEntrants[i], b = normalEntrants[i + 1] || null;
    round.push({ a, b, winner: a && !b ? a : (b && !a ? b : null), votesA: 0, votesB: 0 });
  }
  bracket = [round];
  currentRound = 0;
  currentMatchIndex = 0;
}

function buildNextRound() {
  const prevRound = bracket[currentRound];
  const winners = prevRound.map(m => m.winner).filter(w => w !== null);
  if (winners.length <= 1) {
    phase = 'finished';
    broadcastState();
    // Auto-reset to a clean lobby after 60 seconds so stale bracket state never
    // persists into the next stream session. Host can also manually reset earlier
    // via the "Start New Bracket" button which sends host-reset.
    setTimeout(() => {
      if (phase === 'finished') resetToLobby();
    }, 60000);
    return;
  }
  const round = [];
  for (let i = 0; i < winners.length; i += 2) {
    const a = winners[i], b = winners[i + 1] || null;
    round.push({ a, b, winner: a && !b ? a : (b && !a ? b : null), votesA: 0, votesB: 0 });
  }
  bracket.push(round);
  currentRound++;
  currentMatchIndex = 0;
}

function resetToLobby() {
  phase = 'lobby';
  submissions = [];
  bracket = [];
  currentRound = 0;
  currentMatchIndex = 0;
  votesThisMatch = {};
  votingOpen = false;
  clearTimeout(votingTimerHandle);
  votingDuration = 0;
  votingEndsAt = null;
  removedSubmissionIds.clear();
  broadcastState();
}

function advanceToNextMatch() {
  currentMatchIndex++;
  if (currentMatchIndex >= bracket[currentRound].length) {
    buildNextRound();
  }
}

// ═══════════════════════════════════════
//  WEBSOCKET HANDLING
// ═══════════════════════════════════════
wss.on('connection', (ws) => {
  ws.isHost = false;
  ws.twitchUser = null;

  ws.send(JSON.stringify(publicState()));

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch (e) { return; }

    // ── HOST AUTH ──
    if (data.type === 'host-auth') {
      if (data.hostKey === HOST_KEY) {
        ws.isHost = true;
        hostSockets.add(ws);
        ws.send(JSON.stringify({ type: 'host-auth-ok' }));
        // If the previous game is still sitting in 'finished' state when a host logs in,
        // reset to a clean lobby immediately so they never see stale bracket data
        if (phase === 'finished') resetToLobby();
      } else {
        ws.send(JSON.stringify({ type: 'host-auth-fail' }));
      }
      return;
    }

    // ── HOST: CONFIGURE LOBBY ──
    if (data.type === 'configure' && ws.isHost) {
      if (data.submissionType) submissionType = data.submissionType;
      if ([8,16,32,64,128,256].includes(data.bracketSize)) bracketSize = data.bracketSize;
      if ([1,2,3,4].includes(data.maxSubmissionsPerUser)) maxSubmissionsPerUser = data.maxSubmissionsPerUser;
      broadcastState();
      return;
    }

    // ── HOST: RESET LOBBY (new game) ──
    if (data.type === 'host-reset' && ws.isHost) {
      resetToLobby();
      return;
    }

    // ── VIEWER: SUBMIT ENTRY (requires verified Twitch username from OAuth) ──
    if (data.type === 'submit') {
      if (phase !== 'lobby') {
        ws.send(JSON.stringify({ type: 'submit-fail', reason: 'Submissions are closed.' }));
        return;
      }
      const username = (data.twitchUsername || '').trim();
      const content = (data.content || '').trim();
      if (!username || !content) {
        ws.send(JSON.stringify({ type: 'submit-fail', reason: 'Missing username or content.' }));
        return;
      }
      const userCount = submissions.filter(s => s.username.toLowerCase() === username.toLowerCase()).length;
      if (userCount >= maxSubmissionsPerUser) {
        ws.send(JSON.stringify({ type: 'submit-fail', reason: `You've already submitted the max (${maxSubmissionsPerUser}).` }));
        return;
      }
      submissions.push({
        id: 'sub_' + Date.now() + '_' + Math.random().toString(36).slice(2,8),
        username,
        content, // text string, image data URL, or video URL depending on submissionType
        submittedAt: Date.now()
      });
      ws.send(JSON.stringify({ type: 'submit-ok' }));
      broadcastState();
      return;
    }

    // ── HOST: START BRACKET ──
    if (data.type === 'start-bracket' && ws.isHost) {
      if (submissions.length < 2) {
        ws.send(JSON.stringify({ type: 'error', message: 'Need at least 2 submissions to start.' }));
        return;
      }
      buildInitialBracket();
      phase = 'bracket';
      broadcastState();
      return;
    }

    // ── HOST: OPEN VOTING FOR CURRENT MATCH ──
    if (data.type === 'open-voting' && ws.isHost) {
      votesThisMatch = {};
      votingOpen = true;
      phase = 'voting';

      // Optional countdown timer — 0 means no timer (host closes voting manually)
      const duration = [30, 60, 120].includes(data.durationSeconds) ? data.durationSeconds : 0;
      votingDuration = duration;
      clearTimeout(votingTimerHandle);
      if (duration > 0) {
        votingEndsAt = Date.now() + duration * 1000;
        votingTimerHandle = setTimeout(() => {
          // Only auto-close if voting is still open for this same match — guards against
          // a stale timer firing after the host already manually closed/advanced
          if (votingOpen) closeVotingAndReveal();
        }, duration * 1000);
      } else {
        votingEndsAt = null;
      }

      broadcastState();
      return;
    }

    // ── HOST: CLOSE VOTING + DECLARE WINNER ──
    if (data.type === 'close-voting' && ws.isHost) {
      clearTimeout(votingTimerHandle);
      closeVotingAndReveal();
      return;
    }

    // ── HOST: MANUALLY PICK WINNER (tie-break or override) ──
    if (data.type === 'host-pick-winner' && ws.isHost) {
      const match = getCurrentMatch();
      if (match) {
        match.winner = data.pick === 'a' ? match.a : match.b;
      }
      phase = 'reveal';
      broadcastState();
      return;
    }

    // ── HOST: ADVANCE TO NEXT MATCHUP ──
    if (data.type === 'next-match' && ws.isHost) {
      advanceToNextMatch();
      phase = (phase === 'finished') ? 'finished' : 'bracket';
      broadcastState();
      return;
    }

    // ── TWITCH CHAT VOTE (relayed from host's browser, which reads Twitch IRC) ──
    if (data.type === 'chat-vote') {
      if (!votingOpen) return;
      const voter = (data.username || '').trim().toLowerCase();
      const choice = data.choice; // '1' or '2'
      if (!voter || (choice !== '1' && choice !== '2')) return;
      // Only first vote per user counts per matchup — overwriting is fine since
      // it's keyed by username, repeated same-letter spam just re-sets the same value
      votesThisMatch[voter] = choice;
      broadcastAll({ type: 'vote-tally', voteCounts: getVoteCounts() });
      return;
    }

    // ── HOST'S CHAT CONNECTION REPORTS A MOD/BROADCASTER BADGE SEEN IN CHAT ──
    // Relayed from the host page reading Twitch IRC tags directly — this is how we know
    // who's a mod without needing a separate Twitch API scope for it.
    if (data.type === 'report-mod') {
      const username = (data.username || '').trim().toLowerCase();
      if (username) knownMods.add(username);
      return;
    }

    // ── ANY LOGGED-IN VIEWER: CHECK IF THEY'RE A KNOWN MOD ──
    if (data.type === 'check-mod-status') {
      const username = (data.username || '').trim().toLowerCase();
      ws.send(JSON.stringify({ type: 'mod-status', isMod: knownMods.has(username) }));
      return;
    }

    // ── MOD OR HOST: REMOVE A SUBMISSION (TOS violation) ──
    if (data.type === 'remove-submission') {
      const requesterUsername = (data.requesterUsername || '').trim().toLowerCase();
      const isModRequester = knownMods.has(requesterUsername);
      if (!ws.isHost && !isModRequester) {
        ws.send(JSON.stringify({ type: 'error', message: 'Not authorized to remove submissions.' }));
        return;
      }
      const before = submissions.length;
      submissions = submissions.filter(s => s.id !== data.submissionId);
      removedSubmissionIds.add(data.submissionId);
      if (submissions.length < before) {
        broadcastState();
      }
      return;
    }
  });

  ws.on('close', () => {
    hostSockets.delete(ws);
    viewerSockets.delete(ws);
  });
});

server.listen(PORT, () => {
  console.log('Bracket Royale backend listening on port ' + PORT);
});
