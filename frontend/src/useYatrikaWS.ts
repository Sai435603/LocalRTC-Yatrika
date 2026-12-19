import { useEffect, useRef, useState } from 'react';
import { resolveWSUrl } from './api';

export type WSStatus = 'connected' | 'reconnecting' | 'disconnected';

export interface SubscriptionTarget {
  type: 'route' | 'stop' | 'vehicle' | 'alerts';
  id: string;
}

export interface WSEvent {
  event: string;
  data?: unknown;
}

/**
 * Manages a single WebSocket connection with exponential backoff reconnect.
 * Calls onReconnect so callers immediately fetch a fresh REST snapshot to recover missed Pub/Sub events.
 */
export function useYatrikaWS(
  subscriptions: SubscriptionTarget[],
  onEvent: (evt: WSEvent) => void,
  onReconnect?: () => void
): WSStatus {
  const [status, setStatus] = useState<WSStatus>('disconnected');
  const onEventRef = useRef(onEvent);
  const onReconnectRef = useRef(onReconnect);
  onEventRef.current = onEvent;
  onReconnectRef.current = onReconnect;

  const subsKey = JSON.stringify(subscriptions);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let timer: number | undefined;
    let cancelled = false;
    let attempt = 0;
    let hasConnectedOnce = false;

    const connect = () => {
      if (cancelled) return;
      setStatus(hasConnectedOnce ? 'reconnecting' : 'disconnected');
      try {
        ws = new WebSocket(resolveWSUrl());
      } catch {
        scheduleReconnect();
        return;
      }

      ws.onopen = () => {
        if (cancelled || !ws) return;
        const isReconnect = hasConnectedOnce;
        hasConnectedOnce = true;
        attempt = 0;
        setStatus('connected');

        for (const sub of subscriptions) {
          ws.send(JSON.stringify({ action: 'subscribe', type: sub.type, id: sub.id }));
        }
        if (isReconnect && onReconnectRef.current) {
          onReconnectRef.current();
        }
      };

      ws.onmessage = (e) => {
        try {
          const parsed = JSON.parse(e.data) as WSEvent;
          onEventRef.current(parsed);
        } catch {
          // ignore malformed messages
        }
      };

      ws.onerror = () => {
        ws?.close();
      };

      ws.onclose = () => {
        if (cancelled) return;
        setStatus('reconnecting');
        scheduleReconnect();
      };
    };

    const scheduleReconnect = () => {
      if (cancelled) return;
      const delay = Math.min(1000 * Math.pow(2, attempt), 15000);
      attempt++;
      timer = window.setTimeout(connect, delay);
    };

    connect();

    return () => {
      cancelled = true;
      if (timer) window.clearTimeout(timer);
      if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
        ws.close();
      }
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [subsKey]);

  return status;
}
