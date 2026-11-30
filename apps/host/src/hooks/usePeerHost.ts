import { useState, useEffect, useRef } from 'react';
import Peer, { DataConnection } from 'peerjs';
import { io, Socket } from 'socket.io-client';
import { listen } from '@tauri-apps/api/event';
import { invoke } from '@tauri-apps/api/core';
import { HostBroadcast, isClientCommand, RoomState } from '@karaokenatin/shared';
import { processCommand, getRoomState } from '../lib/commands';
import { hashToken, generateRoomId, generateJoinToken } from '../lib/security';

/**
 * Public guest page for joining over the internet (GitHub Pages copy of
 * src-tauri/remote-ui). A guest opening `?h=<public peer id>` connects through
 * the public PeerJS broker instead of this host's LAN server.
 */
export const GUEST_PAGE_URL = 'https://theofranz.github.io/KaraokeNatin/';

/**
 * ICE servers for the internet path. STUN only for now: some phones on mobile
 * data sit behind carrier NAT where a direct link fails, and only a TURN relay
 * fixes that. Add one here (urls, username, credential) when you have it — the
 * free Open Relay service this once listed has shut down. Keep in sync with
 * PUBLIC_ICE_SERVERS in remote-ui/index.html.
 */
const PUBLIC_ICE_SERVERS: RTCIceServer[] = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
];

/** Matches MAX_CLIENTS_PER_ROOM in src-tauri/src/signaling.rs. */
const MAX_GUESTS = 10;

/**
 * Hook to manage PeerJS host and WebRTC connections
 */
export function usePeerHost() {
    const [peer, setPeer] = useState<Peer | null>(null);
    const [connections, setConnections] = useState<Map<string, DataConnection>>(new Map());
    const connectionsRef = useRef<Map<string, DataConnection>>(new Map());
    const [lanUrl, setLanUrl] = useState<string>('');
    const [internetUrl, setInternetUrl] = useState<string>('');
    // Held in state so the socket survives re-renders; the cleanup path uses the
    // local `socketInstance` binding instead, so this value is write-only.
    const [, setSocket] = useState<Socket | null>(null);

    // Keep ref in sync with state
    useEffect(() => {
        connectionsRef.current = connections;
    }, [connections]);

    // Sweep for channels that went away without firing 'close'. PeerJS does not
    // reliably emit close when the underlying transport dies (a slept phone, a
    // dropped access point), so `conn.open` is the only honest signal.
    useEffect(() => {
        const REAP_INTERVAL_MS = 15000;
        const timer = setInterval(() => {
            const stale: string[] = [];
            connectionsRef.current.forEach((conn, peerId) => {
                if (!conn.open) stale.push(peerId);
            });
            if (stale.length === 0) return;
            console.log('[PeerHost] Reaping stale connections:', stale);
            setConnections((prev) => {
                const next = new Map(prev);
                stale.forEach((id) => next.delete(id));
                return next;
            });
        }, REAP_INTERVAL_MS);

        return () => clearInterval(timer);
    }, []);

    // Subscribe to room state updates and broadcast to all connected peers
    useEffect(() => {
        // `room_state_public` is emitted by Rust with personal collections
        // already stripped (see emit_state in commands.rs). Do not switch this
        // to `room_state_updated` — that carries the host's private playlists
        // and this handler forwards its payload straight to every guest.
        const broadcast = (message: HostBroadcast) => {
            connectionsRef.current.forEach((conn) => {
                if (conn.open) {
                    conn.send(message);
                }
            });
        };

        const unlistenFull = listen<RoomState>('room_state_public', (event) => {
            broadcast({ type: 'STATE_UPDATE', state: event.payload });
        });

        // Player progress ticks arrive several times a minute and previously
        // resent the entire room — queue plus every public collection — to
        // every guest just to move a timestamp. `player` is a self-contained
        // subtree, so patching it cannot desync the rest.
        const unlistenPlayer = listen<RoomState['player']>('room_player_patch', (event) => {
            broadcast({ type: 'STATE_PATCH', patch: { player: event.payload } });
        });

        return () => {
            unlistenFull.then(fn => fn());
            unlistenPlayer.then(fn => fn());
        };
    }, []);

    useEffect(() => {
        let cancelled = false;
        let peerInstance: Peer | null = null;
        let socketInstance: Socket | null = null;

        const setup = async () => {
        // The broker lives in our own Rust web server, so we need its port
        // before constructing the Peer.
        const port = await invoke<number>('get_server_port');
        if (cancelled) return;

        // Point PeerJS at that broker. Omitting host/port/path makes PeerJS
        // fall back to its public 0.peerjs.com cloud, which put the WebRTC
        // handshake on the internet and made this LAN app unusable offline.
        // `path: '/'` is correct: PeerJS appends 'peerjs', giving '/peerjs'.
        peerInstance = new Peer({
            host: 'localhost',
            port,
            path: '/',
            key: 'peerjs',
            secure: false,
            config: {
                iceServers: [
                    { urls: 'stun:stun.l.google.com:19302' },
                    { urls: 'stun:stun1.l.google.com:19302' },
                ],
            },
        });

        peerInstance.on('open', async (peerId) => {
            console.log('[PeerHost] Peer ID:', peerId);

            // Generate room credentials
            const roomId = generateRoomId();
            const joinToken = generateJoinToken();
            const joinTokenHash = await hashToken(joinToken);

            // Connect to signaling server (same embedded server, same port)
            socketInstance = io(`http://localhost:${port}`);

            // Include peerId when creating room so clients can connect
            socketInstance.emit('CREATE_ROOM', { roomId, joinTokenHash, hostPeerId: peerId });

            socketInstance.on('ROOM_CREATED', async () => {
                console.log('[PeerHost] Room created on signaling server');
                // Get the base URL (http://ip:port) from the backend
                try {
                    const baseUrl = await invoke<string>('get_qr_url');
                    // The token rides in the QR URL. remote-ui reads ?t= and
                    // sends it as joinToken, which the signaling server now
                    // verifies for every join (see signaling.rs JOIN_ROOM).
                    // Without this the token would be unusable and the server
                    // would have to accept anonymous joins.
                    setLanUrl(`${baseUrl}/?t=${encodeURIComponent(joinToken)}`);
                } catch (e) {
                    console.error('Failed to get QR URL:', e);
                    setLanUrl(`${window.location.origin}/?t=${encodeURIComponent(joinToken)}`);
                }
            });

            setSocket(socketInstance);
        });

        peerInstance.on('connection', (conn) => {
            console.log('[PeerHost] New peer connection:', conn.peer);
            setupDataChannelHandlers(conn);
        });

        peerInstance.on('error', (err) => {
            console.error('[PeerHost] Peer error:', err);
        });

        setPeer(peerInstance);
        };

        setup().catch((e) => console.error('[PeerHost] Setup failed:', e));

        // Internet path: the same host also registers on the public PeerJS
        // broker (0.peerjs.com). Its random UUID is the invite: only someone
        // with the link can find this host. Guests that come this way get the
        // same handlers as LAN guests. While the broker is unreachable the
        // internet link is withdrawn and the QR shows the LAN link.
        let publicPeer: Peer | null = null;
        let publicRetry: ReturnType<typeof setTimeout> | null = null;
        let publicFailures = 0;

        const startPublicPeer = () => {
            if (cancelled) return;
            const p = new Peer({ config: { iceServers: PUBLIC_ICE_SERVERS } });
            let retired = false; // set before destroy(), which itself fires 'disconnected'
            let reconnected = false; // one same-id retry per drop
            publicPeer = p;

            const restart = () => {
                if (retired) return;
                retired = true;
                setInternetUrl('');
                p.destroy();
                if (cancelled) return;
                // 5s, 10s, 20s, 40s, then every 60s
                const delay = Math.min(5000 * 2 ** Math.min(publicFailures++, 4), 60000);
                publicRetry = setTimeout(() => { publicRetry = null; startPublicPeer(); }, delay);
            };

            p.on('open', (publicId) => {
                if (cancelled || retired) return;
                console.log('[PeerHost] Public peer ID:', publicId);
                publicFailures = 0;
                reconnected = false;
                setInternetUrl(`${GUEST_PAGE_URL}?h=${encodeURIComponent(publicId)}`);
            });
            p.on('connection', (conn) => {
                console.log('[PeerHost] New internet peer connection:', conn.peer);
                setupDataChannelHandlers(conn);
            });
            // The broker drops idle websockets. Re-register once under the same
            // id so the link already shared keeps working; if that fails too,
            // start over with a new id (and a new link) after a backoff.
            p.on('disconnected', () => {
                if (cancelled || retired) return;
                if (!reconnected) {
                    reconnected = true;
                    p.reconnect();
                } else {
                    restart();
                }
            });
            p.on('error', (err) => {
                if (cancelled) return;
                console.warn('[PeerHost] Public peer error (LAN joining unaffected):', err);
                // PeerJS reports a broker drop as an error *before* firing
                // 'disconnected'; leave those to the handler above so the same
                // id (and the links already shared) survive a short blip.
                // peer-unavailable concerns outgoing calls only.
                const transient = ['network', 'socket-error', 'socket-closed', 'peer-unavailable'];
                if (!transient.includes(err.type)) restart();
            });
        };
        startPublicPeer();

        return () => {
            // Guards against the effect's async setup finishing after unmount,
            // which would otherwise leave an orphaned Peer and socket alive.
            cancelled = true;
            peerInstance?.destroy();
            if (publicRetry) clearTimeout(publicRetry);
            publicPeer?.destroy();
            socketInstance?.disconnect();
        };
    }, []);

    const setupDataChannelHandlers = (conn: DataConnection) => {
        conn.on('open', () => {
            // Same cap the LAN signaling server enforces (MAX_CLIENTS_PER_ROOM);
            // internet guests bypass that server, so enforce it here too.
            if (connectionsRef.current.size >= MAX_GUESTS) {
                console.warn('[PeerHost] Room full, refusing:', conn.peer);
                conn.close();
                return;
            }
            console.log('[PeerHost] DataChannel open:', conn.peer);
            setConnections((prev) => new Map(prev).set(conn.peer, conn));

            // Send initial state
            sendStateUpdate(conn);
        });

        conn.on('data', async (data) => {
            console.log('[PeerHost] Received data:', data);

            // Handle SEARCH command separately (not a standard ClientCommand)
            // eslint-disable-next-line @typescript-eslint/no-explicit-any
            const msg = data as Record<string, any>;
            if (msg && msg.type === 'SEARCH' && typeof msg.query === 'string') {
                console.log('[PeerHost] Processing SEARCH:', msg.query);
                try {
                                const results = await invoke('search_youtube', {
                        query: msg.query,
                        // Guests choose this; keep it to a sane page size.
                        limit: Math.min(Math.max(Number(msg.limit) || 5, 1), 20)
                    });
                    conn.send({ type: 'SEARCH_RESULTS', results });
                } catch (error) {
                    console.error('[PeerHost] Search failed:', error);
                    conn.send({
                        type: 'ERROR',
                        code: 'SEARCH_FAILED',
                        message: error instanceof Error ? error.message : 'Search failed'
                    });
                }
                return;
            }

            // PING/PONG existed in the protocol but nothing ever answered a
            // PING, so guests had no way to tell a live channel from a dead
            // one. Answer before the generic command path, since PING is a
            // liveness probe rather than a state mutation.
            if (msg && msg.type === 'PING') {
                const pong: HostBroadcast = { type: 'PONG', serverTime: Date.now() };
                try {
                    conn.send(pong);
                } catch (e) {
                    console.warn('[PeerHost] Failed to answer PING:', e);
                }
                return;
            }

            if (isClientCommand(data)) {
                console.log('[PeerHost] Received command:', data);
                try {
                    // Process command in Rust backend
                    await processCommand(data);
                    // State update will be broadcast via Tauri event
                } catch (error) {
                    console.error('[PeerHost] Command processing failed:', error);
                    const errorMsg: HostBroadcast = {
                        type: 'ERROR',
                        code: 'COMMAND_FAILED',
                        message: error instanceof Error ? error.message : 'Unknown error',
                    };
                    conn.send(errorMsg);
                }
            }
        });

        conn.on('close', () => {
            console.log('[PeerHost] Connection closed:', conn.peer);
            dropConnection(conn.peer);
        });

        // Without this, a guest whose phone slept or briefly dropped Wi-Fi —
        // the normal case at a party — stayed in the connection map forever.
        // Every subsequent broadcast then tried to write to a dead channel and
        // the client count was permanently wrong.
        conn.on('error', (err) => {
            console.warn('[PeerHost] Connection error, dropping peer:', conn.peer, err);
            dropConnection(conn.peer);
        });
    };

    const dropConnection = (peerId: string) => {
        setConnections((prev) => {
            if (!prev.has(peerId)) return prev;
            const next = new Map(prev);
            next.delete(peerId);
            return next;
        });
    };

    const sendStateUpdate = async (conn: DataConnection) => {
        try {
            const state = await getRoomState();
            const publicState = {
                ...state,
                playlists: (state.playlists || []).filter(
                    (c: { visibility: string }) => c.visibility === 'public'
                ),
            };
            const broadcast: HostBroadcast = {
                type: 'STATE_UPDATE',
                state: publicState,
            };
            conn.send(broadcast);
        } catch (error) {
            console.error('[PeerHost] Failed to send state update:', error);
        }
    };

    const broadcastToAll = (message: HostBroadcast) => {
        connections.forEach((conn) => {
            if (conn.open) {
                conn.send(message);
            }
        });
    };

    return {
        peer,
        // Prefer the internet link (works from any network); fall back to the
        // LAN link while the public broker is unreachable.
        connectionUrl: internetUrl || lanUrl,
        lanUrl,
        connectedClients: connections.size,
        broadcastToAll,
    };
}


