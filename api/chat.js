export const config = { runtime: 'edge' };

export default async function handler(req) {
  if (req.method !== 'POST') return new Response('Method not allowed', { status: 405 });

  const { message, parentId } = await req.json();
  const token = process.env.OPENAI_ACCESS_TOKEN;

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

  const r = await fetch('https://chatgpt.com/backend-api/conversation', {
    method: 'POST',
    headers: {
      'Authorization': `Bearer ${token}`,
      'Content-Type': 'application/json',
      'Accept': 'text/event-stream',
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36',
      'Origin': 'https://chatgpt.com',
      'Referer': 'https://chatgpt.com/',
    },
    body: JSON.stringify(payload),
  });

  if (!r.ok) {
    const t = await r.text();
    return new Response(JSON.stringify({ error: `Upstream ${r.status}: ${t.slice(0,300)}` }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  }

  // stream transform: chỉ đẩy delta ra client
  const stream = new ReadableStream({
    async start(controller) {
      const reader = r.body.getReader();
      const dec = new TextDecoder();
      let buf = '';
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        const lines = buf.split('\n');
        buf = lines.pop();
        for (const line of lines) {
          if (!line.startsWith('data: ')) continue;
          const d = line.slice(6);
          if (d === '[DONE]') { controller.enqueue(new TextEncoder().encode(`data: {"done":true}\n\n`)); continue; }
          try {
            const j = JSON.parse(d);
            const p = j.message?.content?.parts?.[0];
            if (typeof p === 'string') {
              controller.enqueue(new TextEncoder().encode(`data: ${JSON.stringify({ delta: p, id: j.message?.id })}\n\n`));
            }
          } catch {}
        }
      }
      controller.close();
    }
  });

  return new Response(stream, {
    headers: {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
    },
  });
}
