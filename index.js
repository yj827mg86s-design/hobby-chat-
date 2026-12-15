// ひまつぶし趣味チャット - Cloudflare Workers + Durable Objects（単一ファイル版）
// サーバーロジックとHTMLページ（トップ／利用規約／プライバシーポリシー）を
// この index.js 1ファイルにまとめています。wrangler.toml と2ファイルで公開できます。
// 1つのDurable Objectでマッチング待ち行列とチャットルームを管理します。


const MAX_MSG_LEN = 500;
const MAX_NICK_LEN = 20;
const MAX_COMMENT_LEN = 60;
const CALL_MAX_MS = 30 * 60 * 1000; // 通話は最大30分

// 連絡先らしき文字列を伏せ字にする
function maskContacts(text) {
  let t = String(text);
  // URL
  t = t.replace(/https?:\/\/[^\s]+/gi, "[非表示]");
  t = t.replace(/\b[a-z0-9-]+\.(com|net|jp|io|me|co|org|xyz|site|online|link)\b/gi, "[非表示]");
  // メールアドレス
  t = t.replace(/[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}/gi, "[非表示]");
  // 電話番号（ハイフンあり/なし）
  t = t.replace(/0\d{1,4}[- ]?\d{1,4}[- ]?\d{3,4}/g, "[非表示]");
  // LINE ID の申告パターン
  t = t.replace(/(line|ライン)\s*(id|ID|アイディー)?\s*[:：は]?\s*[a-zA-Z0-9._-]{3,}/gi, "[非表示]");
  t = t.replace(/@[a-zA-Z0-9._-]{3,}/g, "[非表示]"); // SNSアカウント名らしきもの
  return t;
}

// 禁止表現（会う約束・性的勧誘など）。含まれていたら送信を拒否する
const NG_PATTERNS = [
  /会おう|会いたい|会える|待ち合わせ|ホテル|泊ま(ろう|りたい)/,
  /未成年|中学生|高校生|小学生|JC|JK|JS/i,
  /セフレ|援交|パパ活|ママ活|売春|買春/,
  /写真送って|写メ送って|裸|下着/,
];

function containsNG(text) {
  return NG_PATTERNS.some((re) => re.test(text));
}

function sanitizeProfile(nickname, comment) {
  let nick = maskContacts(String(nickname || "").trim()).slice(0, MAX_NICK_LEN);
  let com = maskContacts(String(comment || "").trim()).slice(0, MAX_COMMENT_LEN);
  if (containsNG(nick) || containsNG(com)) return null;
  if (!nick) nick = "ゲスト";
  return { nickname: nick, comment: com };
}

export class ChatHub {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    // topic -> 待機中セッションの配列
    this.waiting = new Map();
    // sessionId -> session
    this.sessions = new Map();
    // ブロック済みペア "idA|idB"（小さい順）
    this.blockedPairs = new Set();
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected WebSocket", { status: 426 });
      }
      const pair = new WebSocketPair();
      const [client, server] = [pair[0], pair[1]];
      this.handleSession(server);
      return new Response(null, { status: 101, webSocket: client });
    }
    return new Response("Not found", { status: 404 });
  }

  handleSession(ws) {
    ws.accept();
    const session = {
      id: crypto.randomUUID(),
      ws,
      topic: null,
      profile: { nickname: "ゲスト", comment: "" },
      partner: null, // 相手セッション
      state: "idle", // idle | waiting | chatting
      callStartedAt: null,
    };
    this.sessions.set(session.id, session);

    ws.addEventListener("message", (event) => {
      let data;
      try {
        data = JSON.parse(event.data);
      } catch {
        return;
      }
      this.onMessage(session, data);
    });

    const cleanup = () => this.disconnect(session);
    ws.addEventListener("close", cleanup);
    ws.addEventListener("error", cleanup);
  }

  send(session, obj) {
    try {
      session.ws.send(JSON.stringify(obj));
    } catch {
      /* 切断済みは無視 */
    }
  }

  onMessage(session, data) {
    switch (data.type) {
      case "join": {
        const profile = sanitizeProfile(data.nickname, data.comment);
        if (!profile) {
          this.send(session, { type: "error", message: "ニックネームかコメントに使えない表現が含まれています。" });
          return;
        }
        session.profile = profile;
        session.topic = String(data.topic || "雑談").slice(0, 40);
        this.leaveRoom(session, false);
        this.enqueue(session);
        break;
      }
      case "msg": {
        if (!session.partner) return;
        let text = String(data.text || "").slice(0, MAX_MSG_LEN).trim();
        if (!text) return;
        if (containsNG(text)) {
          this.send(session, { type: "error", message: "この表現は送れません。ルールを確認してください。" });
          return;
        }
        text = maskContacts(text);
        this.send(session.partner, { type: "msg", text, from: session.profile.nickname });
        this.send(session, { type: "msg", text, from: "you" });
        break;
      }
      case "signal": {
        // WebRTCシグナリング（offer/answer/ICE候補/通話リクエスト等）を相手へ中継
        if (!session.partner) return;
        const kind = String(data.kind || "");
        if (kind === "call-request") {
          session.callStartedAt = Date.now();
        }
        if (kind === "call-end" || kind === "call-decline") {
          session.callStartedAt = null;
          if (session.partner) session.partner.callStartedAt = null;
        }
        // 通話時間の上限チェック
        if (
          session.callStartedAt &&
          Date.now() - session.callStartedAt > CALL_MAX_MS &&
          kind !== "call-end"
        ) {
          this.send(session, { type: "signal", kind: "call-timeout" });
          this.send(session.partner, { type: "signal", kind: "call-timeout" });
          session.callStartedAt = null;
          session.partner.callStartedAt = null;
          return;
        }
        this.send(session.partner, { type: "signal", kind, payload: data.payload || null });
        break;
      }
      case "next": {
        // 今の相手と別れて、同じテーマで次の人を探す
        this.leaveRoom(session, true);
        if (session.topic) this.enqueue(session);
        break;
      }
      case "leave": {
        this.leaveRoom(session, true);
        session.state = "idle";
        this.send(session, { type: "left" });
        break;
      }
      case "report": {
        if (session.partner) {
          const key = [session.id, session.partner.id].sort().join("|");
          this.blockedPairs.add(key);
          // 運営確認用に最小限だけ記録（本文は保存しない）
          console.log("report", { topic: session.topic, at: new Date().toISOString() });
        }
        this.leaveRoom(session, true);
        session.state = "idle";
        this.send(session, { type: "reported" });
        break;
      }
      case "ping": {
        this.send(session, { type: "pong" });
        break;
      }
    }
  }

  enqueue(session) {
    session.state = "waiting";
    const queue = this.waiting.get(session.topic) || [];
    // 自分以外で、ブロック関係にない待機者を探す
    const idx = queue.findIndex((other) => {
      if (other.id === session.id) return false;
      const key = [session.id, other.id].sort().join("|");
      return !this.blockedPairs.has(key);
    });
    if (idx >= 0) {
      const partner = queue.splice(idx, 1)[0];
      this.waiting.set(session.topic, queue);
      this.match(session, partner);
    } else {
      if (!queue.includes(session)) queue.push(session);
      this.waiting.set(session.topic, queue);
      this.send(session, { type: "waiting", topic: session.topic });
    }
  }

  match(a, b) {
    a.partner = b;
    b.partner = a;
    a.state = "chatting";
    b.state = "chatting";
    this.send(a, { type: "matched", topic: a.topic, partner: b.profile, initiator: true });
    this.send(b, { type: "matched", topic: b.topic, partner: a.profile, initiator: false });
  }

  leaveRoom(session, notifyPartner) {
    // 待機列から外す
    if (session.topic && this.waiting.has(session.topic)) {
      const queue = this.waiting.get(session.topic).filter((s) => s.id !== session.id);
      this.waiting.set(session.topic, queue);
    }
    if (session.partner) {
      const partner = session.partner;
      session.partner = null;
      partner.partner = null;
      session.callStartedAt = null;
      partner.callStartedAt = null;
      if (notifyPartner) {
        partner.state = "idle";
        this.send(partner, { type: "partner-left" });
      }
    }
    if (session.state === "chatting") session.state = "idle";
  }

  disconnect(session) {
    this.leaveRoom(session, true);
    this.sessions.delete(session.id);
  }
}

// ---- 埋め込みHTMLページ ----
const INDEX_HTML = `<!DOCTYPE html>
<html lang="ja">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>ひまつぶし趣味チャット｜知らない人と、好きな話を</title>
<meta name="description" content="趣味や話題でつながる匿名チャット。テーマを選んで、同じ趣味の人と1対1でおしゃべり。登録不要。">
<style>
  :root { --pink:#ff8fab; --pink-d:#fb6f92; --mint:#8fe3cf; --bg:#fff7f9; --ink:#4a3f45; --muted:#9a8a91; }
  * { box-sizing:border-box; -webkit-tap-highlight-color:transparent; }
  body { margin:0; font-family:"Hiragino Maru Gothic ProN","Hiragino Sans",sans-serif; background:var(--bg); color:var(--ink); }
  .wrap { max-width:520px; margin:0 auto; padding:16px 16px 96px; }
  h1 { font-size:22px; text-align:center; margin:12px 0 4px; }
  .sub { text-align:center; color:var(--muted); font-size:13px; margin-bottom:16px; }
  .card { background:#fff; border-radius:20px; padding:16px; box-shadow:0 4px 16px rgba(251,111,146,.12); margin-bottom:14px; }
  label { font-size:13px; font-weight:bold; display:block; margin:10px 0 4px; }
  input[type=text] { width:100%; padding:12px; border:2px solid #ffe0e9; border-radius:14px; font-size:16px; }
  .cat { font-weight:bold; margin:16px 0 8px; font-size:15px; }
  .topics { display:flex; flex-wrap:wrap; gap:8px; }
  .topic { border:2px solid #ffe0e9; background:#fff; border-radius:999px; padding:9px 16px; font-size:14px; cursor:pointer; }
  .topic.sel { background:var(--pink); border-color:var(--pink); color:#fff; font-weight:bold; }
  .btn { display:block; width:100%; padding:16px; border:none; border-radius:999px; font-size:17px; font-weight:bold; cursor:pointer; }
  .btn-main { background:linear-gradient(135deg,var(--pink),var(--pink-d)); color:#fff; }
  .btn-main:disabled { opacity:.4; }
  .btn-sub { background:#fff; border:2px solid #ffe0e9; color:var(--ink); }
  .rules { font-size:12px; color:var(--muted); line-height:1.7; }
  .agree { display:flex; gap:8px; align-items:flex-start; font-size:13px; margin:12px 0; }
  .hidden { display:none !important; }
  .waiting { text-align:center; padding:48px 16px; }
  .dots { font-size:28px; letter-spacing:6px; animation:blink 1.2s infinite; }
  @keyframes blink { 50% { opacity:.25; } }
  .partner-card { display:flex; gap:12px; align-items:center; }
  .avatar { width:52px; height:52px; border-radius:50%; background:linear-gradient(135deg,var(--mint),var(--pink)); display:flex; align-items:center; justify-content:center; font-size:24px; color:#fff; flex:none; }
  .pname { font-weight:bold; font-size:16px; }
  .pcomment { font-size:13px; color:var(--muted); }
  #messages { display:flex; flex-direction:column; gap:8px; min-height:300px; max-height:52vh; overflow-y:auto; padding:8px 2px; }
  .msg { max-width:78%; padding:10px 14px; border-radius:18px; font-size:15px; line-height:1.5; word-break:break-word; }
  .msg.me { align-self:flex-end; background:var(--pink); color:#fff; border-bottom-right-radius:4px; }
  .msg.them { align-self:flex-start; background:#fff; border:2px solid #ffeef3; border-bottom-left-radius:4px; }
  .msg.sys { align-self:center; background:none; color:var(--muted); font-size:12px; }
  .composer { display:flex; gap:8px; margin-top:10px; }
  .composer input { flex:1; }
  .composer button { flex:none; padding:0 20px; border:none; border-radius:999px; background:var(--pink-d); color:#fff; font-weight:bold; font-size:15px; }
  .actions { display:grid; grid-template-columns:1fr 1fr 1fr; gap:8px; margin-top:12px; }
  .actions button { padding:12px 4px; border-radius:14px; border:2px solid #ffe0e9; background:#fff; font-size:13px; font-weight:bold; cursor:pointer; }
  #callBar { text-align:center; padding:12px; background:#fff; border-radius:16px; margin-bottom:10px; box-shadow:0 4px 16px rgba(251,111,146,.12); }
  #callBar button { margin:4px; padding:10px 18px; border:none; border-radius:999px; font-weight:bold; cursor:pointer; }
  .ok { background:var(--mint); } .ng { background:#ffd6de; }
  footer { text-align:center; font-size:12px; color:var(--muted); margin-top:24px; line-height:2; }
  footer a { color:var(--muted); }
  /* 広告枠（審査通過後に広告コードを入れる場所） */
  .ad-slot { min-height:0; text-align:center; margin:12px 0; }
</style>
</head>
<body>
<div class="wrap">
  <h1>ひまつぶし趣味チャット</h1>
  <p class="sub">知らない人と、好きな話を。登録不要・匿名1対1</p>

  <!-- ロビー -->
  <section id="screen-lobby">
    <div class="card">
      <label>ニックネーム（任意）</label>
      <input type="text" id="nickname" maxlength="20" placeholder="例：むぎ">
      <label>一言コメント（任意）</label>
      <input type="text" id="comment" maxlength="60" placeholder="例：ラーメン二郎が好きです">
    </div>
    <div class="card">
      <div style="font-weight:bold">話したいテーマを選んでね</div>
      <div id="topicList"></div>
    </div>
    <div class="card">
      <div class="rules">
        ・18歳未満は利用できません<br>
        ・連絡先（LINE・電話番号・SNS）の交換、会う約束は禁止です（自動で伏せ字になります）<br>
        ・性的な話、嫌がらせ、未成年への誘引は禁止です<br>
        ・困ったら「通報・ブロック」ですぐに離れられます
      </div>
      <label class="agree"><input type="checkbox" id="agree"> <span>18歳以上で、<a href="/terms.html" target="_blank">利用規約</a>と<a href="/privacy.html" target="_blank">プライバシーポリシー</a>に同意します</span></label>
      <button class="btn btn-main" id="startBtn" disabled>相手を探す</button>
    </div>
    <div class="ad-slot" id="ad-lobby"><!-- 広告コードはここ --></div>
  </section>

  <!-- 待機 -->
  <section id="screen-waiting" class="hidden">
    <div class="card waiting">
      <div class="dots">💬</div>
      <p id="waitingText">相手を探しています…</p>
      <p class="rules">同じテーマで待っている人が来ると、自動でつながります。</p>
      <button class="btn btn-sub" id="cancelBtn">やめる</button>
    </div>
  </section>

  <!-- チャット -->
  <section id="screen-chat" class="hidden">
    <div class="card partner-card">
      <div class="avatar">💬</div>
      <div>
        <div class="pname" id="partnerName">ゲスト</div>
        <div class="pcomment" id="partnerComment"></div>
        <div class="pcomment" id="chatTopic"></div>
      </div>
    </div>
    <div id="callBar" class="hidden">
      <div id="callStatus"></div>
      <div id="callButtons"></div>
    </div>
    <div id="messages"></div>
    <div class="composer">
      <input type="text" id="msgInput" maxlength="500" placeholder="メッセージを入力">
      <button id="sendBtn">送信</button>
    </div>
    <div class="actions">
      <button id="callBtn">📞 通話する</button>
      <button id="nextBtn">次の人へ</button>
      <button id="reportBtn">通報・ブロック</button>
    </div>
    <div class="actions" style="grid-template-columns:1fr">
      <button id="leaveBtn">終了する</button>
    </div>
    <div class="ad-slot" id="ad-chat"><!-- 広告コードはここ --></div>
  </section>

  <footer>
    <a href="/terms.html">利用規約</a> ｜ <a href="/privacy.html">プライバシーポリシー</a><br>
    © ひまつぶし趣味チャット
  </footer>
</div>

<script>
"use strict";
const CATEGORIES = {
  "グルメ": ["ラーメン","スイーツ","カフェ","自炊・料理","お酒・居酒屋"],
  "ゲーム": ["スマホゲーム","コンシューマーゲーム","レトロゲーム","オンラインゲーム"],
  "音楽": ["J-POP","アニソン","楽器演奏","ライブ・フェス"],
  "スポーツ": ["野球","サッカー","バスケットボール","格闘技","ランニング・筋トレ"],
  "映画・アニメ": ["アニメ","映画","ドラマ","漫画"],
  "旅行": ["国内旅行","海外旅行","温泉"],
  "雑談": ["日常の雑談","仕事の話","夜更かし雑談"]
};
let selectedTopic = null;
let ws = null;
let partner = null;

// テーマ一覧を描画
const topicList = document.getElementById("topicList");
Object.keys(CATEGORIES).forEach(function(cat) {
  const h = document.createElement("div"); h.className = "cat"; h.textContent = cat;
  topicList.appendChild(h);
  const box = document.createElement("div"); box.className = "topics";
  CATEGORIES[cat].forEach(function(t) {
    const b = document.createElement("button");
    b.className = "topic"; b.textContent = t;
    b.onclick = function() {
      selectedTopic = cat + "：" + t;
      document.querySelectorAll(".topic").forEach(function(x){ x.classList.remove("sel"); });
      b.classList.add("sel");
      updateStart();
    };
    box.appendChild(b);
  });
  topicList.appendChild(box);
});

const agree = document.getElementById("agree");
const startBtn = document.getElementById("startBtn");
function updateStart() { startBtn.disabled = !(agree.checked && selectedTopic); }
agree.onchange = updateStart;

function show(id) {
  ["screen-lobby","screen-waiting","screen-chat"].forEach(function(s){
    document.getElementById(s).classList.toggle("hidden", s !== id);
  });
}
function sysMsg(text) { addMsg(text, "sys"); }
function addMsg(text, cls) {
  const box = document.getElementById("messages");
  const d = document.createElement("div");
  d.className = "msg " + cls; d.textContent = text;
  box.appendChild(d); box.scrollTop = box.scrollHeight;
}

function connect() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  ws = new WebSocket(proto + "//" + location.host + "/ws");
  ws.onopen = function() {
    ws.send(JSON.stringify({
      type: "join",
      topic: selectedTopic,
      nickname: document.getElementById("nickname").value,
      comment: document.getElementById("comment").value
    }));
  };
  ws.onmessage = function(ev) { onServer(JSON.parse(ev.data)); };
  ws.onclose = function() {
    endCall(false);
    if (!document.getElementById("screen-chat").classList.contains("hidden")) {
      sysMsg("接続が切れました。トップに戻ります。");
      setTimeout(function(){ show("screen-lobby"); }, 1500);
    }
  };
  setInterval(function(){ if (ws && ws.readyState === 1) ws.send(JSON.stringify({type:"ping"})); }, 30000);
}

function onServer(data) {
  if (data.type === "waiting") {
    show("screen-waiting");
    document.getElementById("waitingText").textContent = "「" + data.topic + "」で相手を探しています…";
  } else if (data.type === "matched") {
    partner = data.partner;
    show("screen-chat");
    document.getElementById("messages").innerHTML = "";
    document.getElementById("partnerName").textContent = partner.nickname || "ゲスト";
    document.getElementById("partnerComment").textContent = partner.comment || "";
    document.getElementById("chatTopic").textContent = data.topic;
    sysMsg("つながりました。あいさつしてみよう！");
  } else if (data.type === "msg") {
    addMsg(data.text, data.from === "you" ? "me" : "them");
  } else if (data.type === "partner-left") {
    endCall(false);
    sysMsg("相手が退出しました。");
    partner = null;
  } else if (data.type === "error") {
    alert(data.message);
  } else if (data.type === "signal") {
    onSignal(data.kind, data.payload);
  } else if (data.type === "reported") {
    show("screen-lobby");
    alert("通報を受け付けました。相手とは二度とつながりません。");
  }
}

startBtn.onclick = function() { show("screen-waiting"); connect(); };
document.getElementById("cancelBtn").onclick = function() {
  if (ws) ws.close();
  show("screen-lobby");
};
function sendMsg() {
  const input = document.getElementById("msgInput");
  const text = input.value.trim();
  if (!text || !ws) return;
  ws.send(JSON.stringify({ type: "msg", text: text }));
  input.value = "";
}
document.getElementById("sendBtn").onclick = sendMsg;
document.getElementById("msgInput").addEventListener("keydown", function(e){
  if (e.key === "Enter" && !e.isComposing) sendMsg();
});
document.getElementById("nextBtn").onclick = function() {
  endCall(true);
  partner = null;
  ws.send(JSON.stringify({ type: "next" }));
  show("screen-waiting");
};
document.getElementById("leaveBtn").onclick = function() {
  endCall(true);
  if (ws) ws.close();
  show("screen-lobby");
};
document.getElementById("reportBtn").onclick = function() {
  if (!confirm("この相手を通報・ブロックしますか？")) return;
  endCall(true);
  ws.send(JSON.stringify({ type: "report" }));
};

/* ---- 音声通話（WebRTC） ---- */
let pc = null, localStream = null, callTimer = null, callSeconds = 0, muted = false;
const callBar = document.getElementById("callBar");
const callStatus = document.getElementById("callStatus");
const callButtons = document.getElementById("callButtons");

function signal(kind, payload) {
  if (ws) ws.send(JSON.stringify({ type: "signal", kind: kind, payload: payload || null }));
}
function setCallUI(status, buttons) {
  callBar.classList.remove("hidden");
  callStatus.textContent = status;
  callButtons.innerHTML = "";
  buttons.forEach(function(b) {
    const btn = document.createElement("button");
    btn.textContent = b.label; btn.className = b.cls || "";
    btn.onclick = b.fn;
    callButtons.appendChild(btn);
  });
}
async function getMic() {
  try {
    localStream = await navigator.mediaDevices.getUserMedia({ audio: true, video: false });
    return true;
  } catch (e) {
    alert("マイクを使えませんでした。ブラウザのマイク許可を確認してください。");
    return false;
  }
}
function createPC() {
  pc = new RTCPeerConnection({ iceServers: [{ urls: "stun:stun.l.google.com:19302" }] });
  localStream.getTracks().forEach(function(t){ pc.addTrack(t, localStream); });
  pc.ontrack = function(ev) {
    let audio = document.getElementById("remoteAudio");
    if (!audio) { audio = document.createElement("audio"); audio.id = "remoteAudio"; audio.autoplay = true; document.body.appendChild(audio); }
    audio.srcObject = ev.streams[0];
  };
  pc.onicecandidate = function(ev) {
    if (ev.candidate) signal("ice", ev.candidate.toJSON());
  };
  pc.onconnectionstatechange = function() {
    if (pc && (pc.connectionState === "failed" || pc.connectionState === "disconnected")) {
      sysMsg("通話がつながりませんでした（回線環境による場合があります）。");
      endCall(false);
    }
  };
}
function startCallTimer() {
  callSeconds = 0;
  clearInterval(callTimer);
  callTimer = setInterval(function() {
    callSeconds++;
    const m = String(Math.floor(callSeconds / 60)).padStart(2, "0");
    const s = String(callSeconds % 60).padStart(2, "0");
    callStatus.textContent = "通話中 " + m + ":" + s + "（最大30分）";
    if (callSeconds >= 30 * 60) { sysMsg("30分になったので通話を終了しました。"); endCall(true); }
  }, 1000);
}
function inCallUI() {
  setCallUI("通話中 00:00（最大30分）", [
    { label: muted ? "ミュート解除" : "ミュート", fn: function() {
        muted = !muted;
        if (localStream) localStream.getAudioTracks().forEach(function(t){ t.enabled = !muted; });
        inCallUI();
      } },
    { label: "通話を切る", cls: "ng", fn: function(){ endCall(true); } }
  ]);
  startCallTimer();
}
function endCall(notify) {
  if (notify) signal("call-end");
  clearInterval(callTimer);
  if (pc) { pc.close(); pc = null; }
  if (localStream) { localStream.getTracks().forEach(function(t){ t.stop(); }); localStream = null; }
  muted = false;
  callBar.classList.add("hidden");
}

document.getElementById("callBtn").onclick = async function() {
  if (!partner) { alert("相手とつながってから通話できます。"); return; }
  if (!(await getMic())) return;
  createPC();
  signal("call-request");
  setCallUI("相手の応答を待っています…", [
    { label: "やめる", cls: "ng", fn: function(){ endCall(true); } }
  ]);
};

async function onSignal(kind, payload) {
  if (kind === "call-request") {
    setCallUI((partner ? partner.nickname : "相手") + " さんから通話リクエスト", [
      { label: "応答する", cls: "ok", fn: async function() {
          if (!(await getMic())) { signal("call-decline"); callBar.classList.add("hidden"); return; }
          createPC();
          signal("call-accept");
          setCallUI("接続中…", []);
        } },
      { label: "辞退する", cls: "ng", fn: function(){ signal("call-decline"); callBar.classList.add("hidden"); } }
    ]);
  } else if (kind === "call-accept") {
    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    signal("offer", offer);
    setCallUI("接続中…", []);
  } else if (kind === "offer") {
    await pc.setRemoteDescription(new RTCSessionDescription(payload));
    const answer = await pc.createAnswer();
    await pc.setLocalDescription(answer);
    signal("answer", answer);
    inCallUI();
  } else if (kind === "answer") {
    await pc.setRemoteDescription(new RTCSessionDescription(payload));
    inCallUI();
  } else if (kind === "ice") {
    if (pc) { try { await pc.addIceCandidate(new RTCIceCandidate(payload)); } catch(e) {} }
  } else if (kind === "call-decline") {
    sysMsg("相手が通話を辞退しました。");
    endCall(false);
  } else if (kind === "call-end") {
    sysMsg("通話が終了しました。");
    endCall(false);
  } else if (kind === "call-timeout") {
    sysMsg("30分になったので通話を終了しました。");
    endCall(false);
  }
}
</script>
</body>
</html>
`;

const TERMS_HTML = `<!DOCTYPE html>
<html lang="ja"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>利用規約｜ひまつぶし趣味チャット</title><style>body{font-family:"Hiragino Sans",sans-serif;max-width:680px;margin:0 auto;padding:24px 16px 64px;line-height:1.8;color:#4a3f45;background:#fff7f9}h1{font-size:20px}h2{font-size:16px;margin-top:28px}.note{background:#fff;border-radius:12px;padding:12px 16px;font-size:13px}a{color:#fb6f92}</style></head><body>
<h1>ひまつぶし趣味チャット 利用規約（ドラフト）</h1>
<p class="note">⚠️ これは公開準備のためのドラフトです。法律の専門家による確認を受けたものではありません。公開前に内容を自分の言葉で確認し、不安な点は弁護士等の専門家に相談してください。</p>
<p class="note">の部分は、公開前に運営者自身が埋める項目です。</p>
<p>最終更新日：</p>
<p>本規約は、（以下「運営者」）が提供する匿名チャットサービス「ひまつぶし趣味チャット」（以下「本サービス」）の利用条件を定めるものです。利用者は、本サービスを利用することにより本規約に同意したものとみなします。</p>
<h2>第1条（サービス内容）</h2>
<p>本サービスは、趣味や話題のテーマごとに、見知らぬ利用者同士をランダムに1対1でマッチングし、テキストチャットおよび音声通話を提供する無料サービスです。利用登録は不要です。</p>
<h2>第2条（利用資格）</h2>
<ol>
<li>本サービスは<strong>18歳以上</strong>の方のみ利用できます。18歳未満の方の利用は禁止します。</li>
<li>年齢を偽って利用すること、未成年を探す・誘う行為は禁止します。</li>
<li>運営者は、未成年と思われる利用者について、警告なく接続を終了し、以後の利用を制限できるものとします。</li>
</ol>
<h2>第3条（禁止行為）</h2>
<p>利用者は、以下の行為をしてはなりません。</p>
<ol>
<li>連絡先（LINE ID、電話番号、メールアドレス、SNSアカウント、URL等）の交換・掲載</li>
<li>実際に会う約束、待ち合わせの取り決め</li>
<li>性的な内容の送信・要求、わいせつな画像・音声の送信</li>
<li>未成年への誘引、年齢確認を目的とした執拗な質問</li>
<li>相手が嫌がっているにもかかわらず、しつこく要求・送信を繰り返す行為（ハラスメント）</li>
<li>他人の写真・個人情報の無断掲載、なりすまし</li>
<li>営利目的の勧誘、マルチ商法・投資詐欺等への誘導、宗教勧誘</li>
<li>本サービスの自動化ツールによる利用、複数端末・複数接続によるマッチングの操作</li>
<li>本サービスの運営を妨げる行為、サーバーへの過度な負荷</li>
<li>法令または公序良俗に反する行為、その他運営者が不適切と判断する行為</li>
</ol>
<h2>第4条（安全対策とモデレーション）</h2>
<ol>
<li>本サービスは、連絡先らしき文字列の自動伏せ字化、禁止表現の自動ブロックを行います。ただし、すべての不適切な内容を検出できることを保証するものではありません。</li>
<li>利用者は、相手の行為が不適切だと感じた場合、「通報・ブロック」機能により直ちに接続を終了し、同じ相手と再びマッチングしないようにできます。</li>
<li>運営者は、通報内容を確認し、必要に応じて利用制限等の措置を取ることがあります。ただし、すべての通報への対応・回答を約束するものではありません。</li>
</ol>
<h2>第5条（音声通話）</h2>
<ol>
<li>音声通話は利用者のブラウザ同士の直接接続（WebRTC）で行われ、運営者は通話内容を録音・保存しません。</li>
<li>1回の通話は最大30分です。回線環境により接続できない場合があります。</li>
<li>通話の録音・外部公開は、相手の同意がない限り禁止します。</li>
</ol>
<h2>第6条（知的財産権）</h2>
<p>本サービスに関する権利は運営者に帰属します。利用者が送信したテキスト等の権利は利用者に帰属しますが、運営者は本サービスの運営・改善に必要な範囲でこれを利用できるものとします。</p>
<h2>第7条（免責事項）</h2>
<ol>
<li>本サービスは現状有姿で提供され、運営者はその完全性・正確性・有用性・特定目的への適合性を保証しません。</li>
<li>利用者同士のやり取りにより生じたトラブル・損害について、運営者は責任を負いません。ただし、運営者の故意または重過失による場合はこの限りではありません。</li>
<li>運営者は、システム障害・保守・その他やむを得ない事由により、予告なく本サービスを変更・停止・終了できるものとします。</li>
</ol>
<h2>第8条（広告）</h2>
<p>本サービスには第三者の広告が表示される場合があります。広告の内容および広告先の商品・サービスについて、運営者は責任を負いません。</p>
<h2>第9条（規約の変更）</h2>
<p>運営者は、必要に応じて本規約を変更できます。変更後の規約は、本サービス上に掲載した時点から効力を生じます。</p>
<h2>第10条（準拠法・管轄）</h2>
<p>本規約は日本法に準拠します。本サービスに関して紛争が生じた場合、を第一審の専属的合意管轄裁判所とします。</p>
<h2>お問い合わせ</h2>
<p><a href="/">← トップに戻る</a></p>
</body></html>
`;

const PRIVACY_HTML = `<!DOCTYPE html>
<html lang="ja"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>プライバシーポリシー｜ひまつぶし趣味チャット</title><style>body{font-family:"Hiragino Sans",sans-serif;max-width:680px;margin:0 auto;padding:24px 16px 64px;line-height:1.8;color:#4a3f45;background:#fff7f9}h1{font-size:20px}h2{font-size:16px;margin-top:28px}.note{background:#fff;border-radius:12px;padding:12px 16px;font-size:13px}a{color:#fb6f92}</style></head><body>
<h1>ひまつぶし趣味チャット プライバシーポリシー（ドラフト）</h1>
<p class="note">⚠️ これは公開準備のためのドラフトです。法律の専門家による確認を受けたものではありません。公開前に内容を自分の言葉で確認し、不安な点は弁護士等の専門家に相談してください。</p>
<p class="note">の部分は、公開前に運営者自身が埋める項目です。</p>
<p>最終更新日：</p>
<p>（以下「運営者」）は、匿名チャットサービス「ひまつぶし趣味チャット」（以下「本サービス」）における利用者の情報の取扱いについて、以下のとおり定めます。</p>
<h2>1. 取得する情報</h2>
<p>本サービスは登録不要の匿名サービスであり、氏名・住所・電話番号等の個人情報の入力を求めません。取得する情報は以下のとおりです。</p>
<ol>
<li><strong>ニックネーム・一言コメント</strong>：利用者が任意で入力するもの。マッチングした相手に表示されます。</li>
<li><strong>チャットのメッセージ</strong>：相手への送信のために一時的に中継されます。運営者はメッセージの本文をデータベース等に保存しません。</li>
<li><strong>接続情報</strong>：IPアドレス、ブラウザの種類、接続日時等の技術的情報。サービスの安定運用、不正利用の防止のために、ホスティング事業者（Cloudflare）の仕組みを通じて一時的に記録される場合があります。</li>
<li><strong>通報情報</strong>：通報が行われた日時・テーマ等の最小限の記録（メッセージ本文は含みません）。</li>
</ol>
<h2>2. 音声通話について</h2>
<p>音声通話は利用者のブラウザ同士の直接接続（WebRTC）で行われます。運営者は通話内容を録音・保存・傍受しません。接続の確立のために、IPアドレス等の接続情報が相手のブラウザと交換される場合があります（WebRTCの仕組み上必要なものです）。</p>
<h2>3. 利用目的</h2>
<p>取得した情報は、以下の目的にのみ利用します。</p>
<ol>
<li>本サービスの提供（マッチング、メッセージ・通話の中継）</li>
<li>不正利用・禁止行為の防止、通報への対応</li>
<li>サービスの改善、障害対応</li>
</ol>
<h2>4. 第三者への提供</h2>
<p>運営者は、法令に基づく場合（捜査機関等からの適法な開示請求等）を除き、利用者の情報を第三者に提供しません。</p>
<h2>5. Cookieおよび広告について</h2>
<ol>
<li>本サービスでは、広告配信のために第三者事業者（Google等の広告配信事業者）がCookieを使用する場合があります。</li>
<li>第三者配信事業者は、利用者の興味に応じた広告を表示するために、本サービスや他サイトへのアクセス情報を使用することがあります。</li>
<li>利用者は、ブラウザの設定によりCookieを無効化できます。また、Googleの広告設定ページ（https://adssettings.google.com）から、パーソナライズ広告を無効化できます。</li>
</ol>
<p>4.</p>
<h2>6. 情報の保管期間</h2>
<p>メッセージ本文は保存されません。接続情報・通報記録は、目的達成に必要な期間を超えて保管しません。</p>
<h2>7. 未成年の利用について</h2>
<p>本サービスは18歳以上を対象としています。18歳未満の方は利用できません。</p>
<h2>8. ポリシーの変更</h2>
<p>運営者は、必要に応じて本ポリシーを変更できます。変更後のポリシーは、本サービス上に掲載した時点から効力を生じます。</p>
<h2>9. お問い合わせ</h2>
<p>本ポリシーに関するお問い合わせは、以下までお願いします。</p>
<p><a href="/">← トップに戻る</a></p>
</body></html>
`;

function htmlResponse(html) {
  return new Response(html, {
    headers: { "content-type": "text/html; charset=utf-8" },
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      // 全員を1つのDurable Objectに集める（無料枠で十分な規模）
      const id = env.CHAT_HUB.idFromName("global");
      const stub = env.CHAT_HUB.get(id);
      return stub.fetch(request);
    }
    // HTMLページはこのファイルに埋め込んだものを配信
    if (url.pathname === "/" || url.pathname === "/index.html") {
      return htmlResponse(INDEX_HTML);
    }
    if (url.pathname === "/terms.html" || url.pathname === "/terms") {
      return htmlResponse(TERMS_HTML);
    }
    if (url.pathname === "/privacy.html" || url.pathname === "/privacy") {
      return htmlResponse(PRIVACY_HTML);
    }
    return new Response("Not found", { status: 404 });
  },
};
