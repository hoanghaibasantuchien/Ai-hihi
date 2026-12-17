require('dotenv').config();
const express = require('express');
const fetch = require('node-fetch');
const crypto = require('crypto');
const path = require('path');

const app = express();
app.use(express.json({ limit: '2mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const TOKEN = process.env.OPENAI_ACCESS_TOKEN;
const BASE = 'https://chatgpt.com/backend-api/conversation';

const HEADERS = {
  'Authorization': `Bearer ${TOKEN}`,
  'Content-Type': 'application/json',
  'Accept': 'text/event-stream',
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
  'Origin': 'https://chatgpt.com',
  'Referer': 'https://chatgpt.com/',
};

app.post('/api/chat', async (req, res) => {
  const { message, parentId } = req.body;
  if (!message) return res.status(400).json({ error: 'empty' });

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');

  const payload = {
    action: 'next',
    messages: [{
      id: crypto.randomUUID(),
      author: { role: 'user' },
      content: { content_type: 'text', parts: [message] },
    }],
    parent_message_id: parentId || crypto.randomUUID(),
    model: 'auto',
    timezone_offset_min: -420,
    history_and_training_disabled: true,
  };

  try {
    const r = await fetch(BASE, {
      method: 'POST',
      headers: HEADERS,
      body: JSON.stringify(payload),
    });

    if (!r.ok) {
      const errText = await r.text();
      res.write(`data: ${JSON.stringify({ error: `Upstream ${r.status}: ${errText.slice(0,300)}` })}\n\n`);
      return res.end();
    }

    let buf = '';
    r.body.on('data', chunk => {
      buf += chunk.toString();
      const lines = buf.split('\n');
      buf = lines.pop();
      for (const line of lines) {
        if (!line.startsWith('data: ')) continue;
        const data = line.slice(6);
        if (data === '[DONE]') {
          res.write(`data: ${JSON.stringify({ done: true })}\n\n`);
          continue;
        }
        try {
          const j = JSON.parse(data);
          const p = j.message?.content?.parts?.[0];
          if (typeof p === 'string') {
            res.write(`data: ${JSON.stringify({ delta: p })}\n\n`);
          }
          if (j.message?.id) {
            res.write(`data: ${JSON.stringify({ id: j.message.id })}\n\n`);
          }
        } catch {}
      }
    });

    r.body.on('end', () => res.end());
  } catch (e) {
    res.write(`data: ${JSON.stringify({ error: e.message })}\n\n`);
    res.end();
  }
});

app.get('/api/health', (_, res) => res.json({ ok: true }));
app.listen(process.env.PORT || 3000, () => console.log('Running on :' + (process.env.PORT || 3000)));
