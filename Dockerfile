# For any host that runs Docker (Koyeb, Fly.io, a VPS ...). The host sets PORT; 7777 is the default.
FROM node:22-alpine
WORKDIR /app
COPY server.js mcp_relay.js package.json ./
# Public host: only real signed-in accounts (Google through Supabase). For local tests run
# "ALLOW_DEV=1 node server.js" on your own machine instead of enabling it here.
ENV ALLOW_DEV=0
EXPOSE 7777
CMD ["node", "server.js"]
