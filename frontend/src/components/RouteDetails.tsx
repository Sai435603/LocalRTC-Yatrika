import React, { useCallback, useEffect, useState } from 'react';
import { api, formatETA, formatRelative } from '../api';
import { useYatrikaWS } from '../useYatrikaWS';
import type { ArrivalPrediction, LiveVehicleState, RouteStopDTO, RouteSummary } from '../types';
import { ConfidenceBadge, SourceBadge, StatusPill, WSIndicator } from './Badges';

interface Props {
  routeId: string;
  onBack: () => void;
  onSelectStop: (stopId: string) => void;
}

export function RouteDetails({ routeId, onBack, onSelectStop }: Props) {
  const [route, setRoute] = useState<RouteSummary | null>(null);
  const [stops, setStops] = useState<RouteStopDTO[]>([]);
  const [vehicles, setVehicles] = useState<LiveVehicleState[]>([]);
  const [arrivals, setArrivals] = useState<ArrivalPrediction[]>([]);
  const [direction, setDirection] = useState(0);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const loadSnapshot = useCallback(async () => {
    try {
      const [r, st, v, arr] = await Promise.all([
        api.getRoute(routeId),
        api.getRouteStops(routeId, direction),
        api.getRouteVehicles(routeId),
        api.getRouteArrivals(routeId),
      ]);
      setRoute(r);
      setStops(st.stops || []);
      setVehicles(v.vehicles || []);
      setArrivals(arr.arrivals || []);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load route');
    } finally {
      setLoading(false);
    }
  }, [routeId, direction]);

  useEffect(() => {
    setLoading(true);
    loadSnapshot();
  }, [loadSnapshot]);

  const wsStatus = useYatrikaWS(
    [{ type: 'route', id: routeId }],
    (evt) => {
      if (evt.event === 'vehicle_position_updated' && evt.data) {
        const updated = evt.data as LiveVehicleState;
        setVehicles((prev) => {
          const next = prev.filter((x) => x.vehicle_id !== updated.vehicle_id);
          return [...next, updated];
        });
      } else if (evt.event === 'arrival_predictions_updated' && evt.data) {
        const pred = evt.data as ArrivalPrediction;
        setArrivals((prev) => {
          const next = prev.filter(
            (p) => !(p.stop_id === pred.stop_id && p.vehicle_id === pred.vehicle_id)
          );
          return [...next, pred].sort((a, b) => a.eta_seconds - b.eta_seconds);
        });
      }
    },
    loadSnapshot
  );

  const nextByStop = new Map<string, ArrivalPrediction>();
  for (const a of arrivals) {
    if (!nextByStop.has(a.stop_id)) {
      nextByStop.set(a.stop_id, a);
    }
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <button onClick={onBack} className="text-sm font-medium text-indigo-700 hover:underline">
          ← Back to dashboard
        </button>
        <WSIndicator status={wsStatus} />
      </div>

      {loading && <div className="p-6 bg-white rounded-xl border border-slate-200 text-slate-500">Loading route...</div>}
      {error && <div className="p-4 bg-rose-50 border border-rose-200 rounded-xl text-rose-700 text-sm">{error}</div>}

      {route && (
        <>
          <div className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
            <div className="flex flex-wrap items-start justify-between gap-4">
              <div>
                <div className="flex items-center gap-3">
                  <span className="inline-flex items-center justify-center min-w-[3.25rem] px-3 py-1 rounded-lg bg-indigo-900 text-white font-bold text-lg">
                    {route.route_short_name}
                  </span>
                  <StatusPill status={route.service_status} />
                </div>
                <h1 className="mt-2 text-xl font-semibold text-slate-900">{route.route_long_name}</h1>
                <p className="text-sm text-slate-600 mt-0.5">
                  {route.origin || 'Origin'} → {route.destination || 'Destination'}
                </p>
              </div>
              <div className="text-right text-xs text-slate-500 space-y-1">
                <div>{vehicles.filter((v) => !v.is_stale).length} active live buses</div>
                <div>{route.scheduled_trip_count} scheduled trips</div>
                <div>Last telemetry: {formatRelative(route.last_telemetry_update)}</div>
              </div>
            </div>

            <div className="mt-4 flex gap-2">
              {[0, 1].map((d) => (
                <button
                  key={d}
                  onClick={() => setDirection(d)}
                  className={`px-3 py-1.5 rounded-lg text-xs font-medium border ${
                    direction === d
                      ? 'bg-indigo-600 text-white border-indigo-600'
                      : 'bg-slate-50 text-slate-700 border-slate-200 hover:bg-slate-100'
                  }`}
                >
                  {d === 0 ? 'Outbound' : 'Return'}
                </button>
              ))}
            </div>
          </div>

          <div className="grid gap-6 lg:grid-cols-3">
            {/* Visual Route Strip */}
            <div className="lg:col-span-2 bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
              <h2 className="text-base font-semibold text-slate-900 mb-4">Ordered Stop Sequence</h2>
              {stops.length === 0 ? (
                <p className="text-sm text-slate-500">No stops imported for this direction yet.</p>
              ) : (
                <ol className="relative border-l-2 border-indigo-200 ml-3 space-y-4">
                  {stops.map((s) => {
                    const nextArr = nextByStop.get(s.stop_id);
                    return (
                      <li key={`${s.stop_id}-${s.stop_sequence}`} className="ml-6">
                        <span className="absolute -left-[9px] flex h-4 w-4 items-center justify-center rounded-full bg-white ring-2 ring-indigo-600">
                          <span className={`h-2 w-2 rounded-full ${nextArr?.source === 'live_gps' ? 'bg-emerald-500' : 'bg-indigo-300'}`} />
                        </span>
                        <div className="flex flex-wrap items-center justify-between gap-2 bg-slate-50 rounded-xl p-3 border border-slate-100">
                          <div>
                            <button
                              onClick={() => onSelectStop(s.stop_id)}
                              className="font-medium text-slate-900 hover:text-indigo-700 text-left"
                            >
                              {s.stop_sequence}. {s.stop_name}
                            </button>
                            <div className="text-xs text-slate-500">
                              Code: {s.stop_code || s.stop_id}
                            </div>
                          </div>
                          {nextArr ? (
                            <div className="text-right">
                              <div className="text-sm font-bold text-indigo-900">
                                {formatETA(nextArr.eta_seconds)}
                              </div>
                              <div className="flex items-center justify-end gap-2 mt-0.5">
                                <SourceBadge pred={nextArr} />
                                <ConfidenceBadge confidence={nextArr.confidence} />
                              </div>
                            </div>
                          ) : (
                            <span className="text-xs text-slate-400">No upcoming ETA</span>
                          )}
                        </div>
                      </li>
                    );
                  })}
                </ol>
              )}
            </div>

            {/* Active Tracked Buses */}
            <div className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm h-fit">
              <h2 className="text-base font-semibold text-slate-900 mb-3">Tracked Vehicles</h2>
              {vehicles.length === 0 ? (
                <p className="text-sm text-slate-500">
                  No live GPS telemetry reported recently. This does not necessarily mean no buses are running.
                </p>
              ) : (
                <div className="space-y-3">
                  {vehicles.map((v) => (
                    <div key={v.vehicle_id} className="p-3 rounded-xl border border-slate-200 bg-slate-50">
                      <div className="flex items-center justify-between">
                        <span className="font-semibold text-sm text-slate-900">{v.vehicle_id}</span>
                        <span
                          className={`text-[11px] font-medium px-2 py-0.5 rounded-full ${
                            v.is_stale
                              ? 'bg-amber-100 text-amber-800'
                              : 'bg-emerald-100 text-emerald-800'
                          }`}
                        >
                          {v.is_stale ? 'Stale' : 'Live'}
                        </span>
                      </div>
                      <div className="mt-1 text-xs text-slate-600 grid grid-cols-2 gap-1">
                        <span>Speed: {v.speed_kmh.toFixed(1)} km/h</span>
                        <span>Heading: {v.heading.toFixed(0)}°</span>
                        <span>Updated: {formatRelative(v.recorded_at)}</span>
                        <span className="capitalize">Src: {v.source}</span>
                      </div>
                      {v.source === 'simulator' && (
                        <div className="mt-1.5 text-[10px] text-purple-700 font-medium uppercase">
                          Development Simulator Data
                        </div>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>
        </>
      )}
    </div>
  );
}
