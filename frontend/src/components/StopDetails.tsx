import React, { useCallback, useEffect, useState } from 'react';
import { api, formatETA, formatRelative } from '../api';
import { useYatrikaWS } from '../useYatrikaWS';
import type { ArrivalPrediction, RouteSummary, StopDTO } from '../types';
import { ConfidenceBadge, SourceBadge, WSIndicator } from './Badges';

interface Props {
  stopId: string;
  onBack: () => void;
  onSelectRoute: (routeId: string) => void;
}

export function StopDetails({ stopId, onBack, onSelectRoute }: Props) {
  const [stop, setStop] = useState<StopDTO | null>(null);
  const [routes, setRoutes] = useState<RouteSummary[]>([]);
  const [arrivals, setArrivals] = useState<ArrivalPrediction[]>([]);
  const [error, setError] = useState<string | null>(null);

  const loadSnapshot = useCallback(async () => {
    try {
      const [sRes, aRes] = await Promise.all([api.getStop(stopId), api.getStopArrivals(stopId)]);
      setStop(sRes.stop);
      setRoutes(sRes.routes || []);
      setArrivals(aRes.arrivals || []);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load stop');
    }
  }, [stopId]);

  useEffect(() => {
    loadSnapshot();
  }, [loadSnapshot]);

  const wsStatus = useYatrikaWS(
    [{ type: 'stop', id: stopId }],
    (evt) => {
      if (evt.event === 'arrival_predictions_updated' && evt.data) {
        const pred = evt.data as ArrivalPrediction;
        if (pred.stop_id !== stopId) return;
        setArrivals((prev) => {
          const next = prev.filter((p) => p.vehicle_id !== pred.vehicle_id);
          return [...next, pred].sort((a, b) => a.eta_seconds - b.eta_seconds);
        });
      }
    },
    loadSnapshot
  );

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <button onClick={onBack} className="text-sm font-medium text-indigo-700 hover:underline">
          ← Back to dashboard
        </button>
        <WSIndicator status={wsStatus} />
      </div>

      {error && <div className="p-4 bg-rose-50 border border-rose-200 rounded-xl text-rose-700 text-sm">{error}</div>}

      {stop && (
        <>
          <div className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
            <div className="text-xs font-semibold text-indigo-700 uppercase tracking-wide">
              Stop {stop.stop_code || stop.stop_id}
            </div>
            <h1 className="text-2xl font-bold text-slate-900 mt-1">{stop.stop_name}</h1>
            <p className="text-xs text-slate-500 mt-1">
              {stop.latitude.toFixed(5)}, {stop.longitude.toFixed(5)}
            </p>
            <div className="mt-3 flex flex-wrap gap-2">
              {routes.map((r) => (
                <button
                  key={r.route_id}
                  onClick={() => onSelectRoute(r.route_id)}
                  className="px-2.5 py-1 rounded-lg bg-indigo-50 text-indigo-800 text-xs font-semibold border border-indigo-200 hover:bg-indigo-100"
                >
                  {r.route_short_name}
                </button>
              ))}
            </div>
          </div>

          <div className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
            <h2 className="text-base font-semibold text-slate-900 mb-4">Upcoming Arrivals</h2>
            {arrivals.length === 0 ? (
              <p className="text-sm text-slate-500">
                No live or scheduled arrivals within the upcoming window.
              </p>
            ) : (
              <div className="divide-y divide-slate-100">
                {arrivals.map((a, idx) => (
                  <div key={`${a.route_id}-${a.vehicle_id || a.trip_id || idx}`} className="py-3 flex flex-wrap items-center justify-between gap-3">
                    <div>
                      <div className="flex items-center gap-2">
                        <button
                          onClick={() => onSelectRoute(a.route_id)}
                          className="px-2 py-0.5 rounded bg-indigo-900 text-white text-xs font-bold"
                        >
                          {a.route_short_name || a.route_id}
                        </button>
                        <span className="text-sm font-medium text-slate-800">
                          {a.vehicle_id ? `Bus ${a.vehicle_id}` : `Trip ${a.trip_id || 'Scheduled'}`}
                        </span>
                      </div>
                      <div className="mt-1 flex items-center gap-2">
                        <SourceBadge pred={a} />
                        <ConfidenceBadge confidence={a.confidence} />
                        <span className="text-xs text-slate-400">
                          updated {formatRelative(a.updated_at)}
                        </span>
                      </div>
                    </div>
                    <div className="text-right">
                      <div className="text-lg font-bold text-indigo-900">{formatETA(a.eta_seconds)}</div>
                      {a.distance_meters ? (
                        <div className="text-xs text-slate-500">{(a.distance_meters / 1000).toFixed(1)} km away</div>
                      ) : null}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </>
      )}
    </div>
  );
}
