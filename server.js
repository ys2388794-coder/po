const express = require('express');
const WebSocket = require('ws');
const http = require('http');
const path = require('path');
const { v4: uuidv4 } = require('uuid');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static('.'));
app.use(express.json());

app.get('/', (req, res) => res.send('Signaling Server OK'));
app.get('/health', (req, res) => res.json({status: 'ok'}));

const sessions = new Map();

wss.on('connection', (ws) => {
    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data);
            if (msg.type === 'join') {
                sessions.set(msg.session, { host: ws, viewers: [], offer: null });
                wss.clients.forEach(client => {
                    if (client !== ws && client.readyState === WebSocket.OPEN) {
                        client.send(JSON.stringify({type: 'host_ready', session: msg.session}));
                    }
                });
            } else if (msg.type === 'viewer_join') {
                const session = sessions.get(msg.session);
                if (session) {
                    session.viewers.push(ws);
                    if (session.host?.readyState === WebSocket.OPEN) {
                        session.host.send(JSON.stringify({
                            type: 'viewer_connected',
                            session: msg.session,
                            count: session.viewers.length
                        }));
                    }
                    if (session.offer) {
                        ws.send(JSON.stringify({type: 'offer', offer: session.offer, session: msg.session}));
                    }
                }
            } else if (msg.type === 'register_offer') {
                const session = sessions.get(msg.session);
                if (session) session.offer = msg.offer;
            } else {
                const session = sessions.get(msg.session);
                if (session) {
                    if (msg.to === 'host' && session.host?.readyState === WebSocket.OPEN) {
                        session.host.send(data);
                    } else {
                        session.viewers.forEach(v => {
                            if (v.readyState === WebSocket.OPEN) v.send(data);
                        });
                    }
                }
            }
        } catch(e) {}
    });
    
    ws.on('close', () => {
        for (let [id, session] of sessions) {
            if (session.host === ws) {
                sessions.delete(id);
                break;
            }
            session.viewers = session.viewers.filter(v => v !== ws);
        }
    });
});

const port = process.env.PORT || 3000;
server.listen(port, () => {
    console.log(`Server on port ${port}`);
});