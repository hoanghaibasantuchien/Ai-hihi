export const config = { runtime: 'edge' };

export default async function handler(req) {
  const cors = {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
  };

  if (req.method === 'OPTIONS') {
    return new Response(null, { status: 204, headers: cors });
  }
  if (req.method !== 'POST') {
    return new Response(JSON.stringify({ error: 'POST only' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json', ...cors },
    });
  }

  try {
    let data;
    try {
      data = await req.json();
    } catch {
      return new Response(JSON.stringify({ error: 'Invalid JSON body' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', ...cors },
      });
    }

    const { message, parentId } = data;
    if (!message) {
      return new Response(JSON.stringify({ error: 'Empty message' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', ...cors },
      });
    }

    const token = process.env.DEEPSEEK_TOKEN;
    if (!token) {
      return new Response(JSON.stringify({ error: 'DEEPSEEK_TOKEN not set in env' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', ...cors },
      });
    }

    const upstream = await fetch('https://chat.deepseek.com/api/v0/chat/completion', {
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

    if (!upstream.ok) {
      const errText = await upstream.text();
      return new Response(JSON.stringify({
        error: `Upstream ${upstream.status}: ${errText.slice(0, 300)}`,
      }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', ...cors },
      });
    }

    const encoder = new TextEncoder();
    const decoder = new TextDecoder();

    const stream = new ReadableStream({
      async start(controller) {
        try {
          const reader = upstream.body.getReader();
          let buffer = '';
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });
            const lines = buffer.split('\n');
            buffer = lines.pop();
            for (const line of lines) {
              if (!line.startsWith('data: ')) continue;
              const raw = line.slice(6).trim();
              if (!raw || raw === '[DONE]') continue;
              try {
                const j = JSON.parse(raw);
                const delta = j.choices?.[0]?.delta?.content
                  || j.choices?.[0]?.message?.content
                  || j.v?.content
                  || j.content;
                const id = j.response_message_id || j.message_id || j.chat_message_id;
                if (typeof delta === 'string' && delta.length > 0) {
                  controller.enqueue(encoder.encode(`data: ${JSON.stringify({ delta })}\n\n`));
                }
                if (id) {
                  controller.enqueue(encoder.encode(`data: ${JSON.stringify({ id })}\n\n`));
                }
              } catch {}
            }
          }
          controller.enqueue(encoder.encode(`data: {"done":true}\n\n`));
        } catch (e) {
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ error: e.message })}\n\n`));
        } finally {
          controller.close();
        }
      },
    });

    return new Response(stream, {
      headers: {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
        ...cors,
      },
    });
  } catch (e) {
    return new Response(JSON.stringify({ error: e.message, stack: e.stack }), {
      status: 200,
      headers: { 'Content-Type': 'application/json', ...cors },
    });
  }
}
