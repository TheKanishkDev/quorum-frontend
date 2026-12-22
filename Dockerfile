# Quorum frontend — standalone static image.
# VITE_API_URL is baked in at build time, e.g.
#   docker build --build-arg VITE_API_URL=https://quorum-backend.onrender.com .
FROM node:20-alpine
WORKDIR /app
ARG VITE_API_URL=http://localhost:8080
ENV VITE_API_URL=$VITE_API_URL
COPY package.json ./
COPY index.html ./
COPY src ./src
COPY scripts ./scripts
RUN npm run build
ENV PORT=5173
EXPOSE 5173
CMD ["node", "scripts/serve.mjs", "dist"]
