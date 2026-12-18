export const config = { runtime: 'edge' };

export default async function handler(req) {
  const cors = {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
  };

  if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers: cors });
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

    const { message, parentId, chatSessionId } = data;
    if (!message) {
      return new Response(JSON.stringify({ error: 'Empty message' }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', ...cors },
      });
    }

    const token = process.env.DEEPSEEK_TOKEN;
    if (!token) {
      return new Response(JSON.stringify({ error: 'DEEPSEEK_TOKEN not set' }), {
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
        chat_session_id: chatSessionId || null,
        parent_message_id: parentId || null,
        prompt: message,
        ref_file_ids: [],
        thinking_enabled: false,
        search_enabled: false,
      }),
    });

    if (!upstream.ok) {
      const t = await upstream.text();
      return new Response(JSON.stringify({
        error: `Upstream ${upstream.status}: ${t.slice(0, 400)}`,
      }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', ...cors },
      });
    }

    const encoder = new TextEncoder();
    const decoder = new TextDecoder();

    const stream = new ReadableStream({
      async start(controller) {
        const reader = upstream.body.getReader();
        let buffer = '';
        let sid = chatSessionId || null;
        let mid = parentId || null;
        let producedDelta = false;

        try {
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

              let j;
              try { j = JSON.parse(raw); } catch { continue; }

              // DeepSeek patch format: {"p":"response/content","v":"text"}
              let delta = null;
              if (typeof j.v === 'string' && (j.p === 'response/content' || j.p === 'response/thinking_content')) {
                delta = j.v;
              } else if (j.choices?.[0]?.delta?.content) {
                delta = j.choices[0].delta.content;
              } else if (typeof j.content === 'string') {
                delta = j.content;
              }

              const newSid = j.chat_session_id || j.session_id || j.data?.chat_session_id;
              if (newSid && newSid !== sid) {
                sid = newSid;
                controller.enqueue(encoder.encode(`data: ${JSON.stringify({ sessionId: sid })}\n\n`));
              }

              const newMid = j.response_message_id || j.message_id || j.chat_message_id || j.data?.response_message_id;
              if (newMid && newMid !== mid) {
                mid = newMid;
                controller.enqueue(encoder.encode(`data: ${JSON.stringify({ id: mid })}\n\n`));
              }

              if (delta) {
                producedDelta = true;
                controller.enqueue(encoder.encode(`data: ${JSON.stringify({ delta })}\n\n`));
              } else if (!newSid && !newMid) {
                // cấu trúc lạ — gửi raw 1 lần để debug
                controller.enqueue(encoder.encode(`data: ${JSON.stringify({ raw: raw.slice(0, 240) })}\n\n`));
              }
            }
          }

          if (!producedDelta) {
            controller.enqueue(encoder.encode(`data: ${JSON.stringify({ error: 'No content in upstream stream' })}\n\n`));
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
