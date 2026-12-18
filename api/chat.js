export const config = { runtime: 'edge' };

export default async function handler(req) {
  if (req.method !== 'POST') return new Response('Method not allowed', { status: 405 });

  const { message, parentId } = await req.json();
  if (!message) return new Response(JSON.stringify({ error: 'empty' }), { status: 400 });

  const token = process.env.DEEPSEEK_TOKEN;

  try {
    const r = await fetch('https://chat.deepseek.com/api/v0/chat/completion', {
      method: 'POST',
      headers: {
        'Authorization': `Bearer ${token}`,
        'Content-Type': 'application/json',
        'x-client-platform': 'web',
        'x-client-version': '1.5.0',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
        'Referer': 'https://chat.deepseek.com/',
        'Origin': 'https://chat.deepseek.com',
      },
      body: JSON.stringify({
        chat_session_id: null,
        parent_message_id: parentId || null,
        prompt: message,
        ref_file_ids: [],
        thinking_enabled: false,
        search_enabled: false,
      }),
    });

    if (!r.ok) {
      const t = await r.text();
      return new Response(JSON.stringify({ error: `Upstream ${r.status}: ${t.slice(0, 300)}` }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    const stream = new ReadableStream({
      async start(controller) {
        const reader = r.body.getReader();
        const dec = new TextDecoder();
        const enc = new TextEncoder();
        let buf = '';
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          const lines = buf.split('\n');
          buf = lines.pop();
          for (const line of lines) {
            if (!line.startsWith('data: ')) continue;
            const raw = line.slice(6).trim();
            if (!raw || raw === '[DONE]') continue;
            try {
              const j = JSON.parse(raw);
              const delta = j.choices?.[0]?.delta?.content;
              const id = j.response_message_id || j.message_id || j.chat_message_id;
              if (delta) {
                controller.enqueue(enc.encode(`data: ${JSON.stringify({ delta })}\n\n`));
              }
              if (id) {
                controller.enqueue(enc.encode(`data: ${JSON.stringify({ id })}\n\n`));
              }
            } catch {}
          }
        }
        controller.enqueue(enc.encode(`data: {"done":true}\n\n`));
        controller.close();
      },
    });

    return new Response(stream, {
      headers: {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
      },
    });
  } catch (e) {
    return new Response(JSON.stringify({ error: e.message }), { status: 200 });
  }
}
