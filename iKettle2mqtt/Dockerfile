FROM node:lts-alpine
WORKDIR /app
COPY ./app/package*.json ./
RUN npm ci --only=production
RUN sed -i 's/5000/60000/g' $(grep -rl "aliveTimeoutTimer" node_modules/smarter-devices-promise/)
COPY ./app/app.js .
CMD ["node", "app.js"]
