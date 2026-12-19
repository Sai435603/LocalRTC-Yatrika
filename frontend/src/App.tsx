import React, { useCallback, useEffect, useState } from 'react';
import { api, formatRelative } from './api';
import { useYatrikaWS } from './useYatrikaWS';
import type { LiveVehicleState, RouteSummary, ServiceAlert, StopDTO } from './types';
import { StatusPill, WSIndicator } from './components/Badges';
import { RouteDetails } from './components/RouteDetails';
import { StopDetails } from './components/StopDetails';
import { AdminPanel } from './components/AdminPanel';

type View =
  | { page: 'dashboard' }
  | { page: 'route'; id: string }
  | { page: 'stop'; id: string }
  | { page: 'admin' };

export default function App() {
  const [view, setView] = useState<View>({ page: 'dashboard' });
  const [search, setSearch] = useState('');
  const [routes, setRoutes] = useState<RouteSummary[]>([]);
  const [stops, setStops] = useState<StopDTO[]>([]);
  const [vehicles, setVehicles] = useState<LiveVehicleState[]>([]);
  const [alerts, setAlerts] = useState<ServiceAlert[]>([]);
  const [error, setError] = useState<string | null>(null);

  const loadDashboard = useCallback(async () => {
    try {
      const [rRes, sRes, vRes, aRes] = await Promise.all([
        api.getRoutes(search),
        api.getStops(search),
        api.getVehicles(),
        api.getAlerts(),
      ]);
      setRoutes(rRes.items || []);
      setStops(sRes.items || []);
      setVehicles(vRes.items || []);
      setAlerts(aRes.alerts || []);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Unable to reach LocalRTC Yatrika API');
    }
  }, [search]);

  useEffect(() => {
    if (view.page === 'dashboard') {
      loadDashboard();
    }
  }, [view.page, loadDashboard]);

  const wsStatus = useYatrikaWS(
    [{ type: 'alerts', id: 'all' }],
    (evt) => {
      if (evt.event === 'service_alert_updated' && evt.data) {
        const alert = evt.data as ServiceAlert;
        setAlerts((prev) => [alert, ...prev.filter((a) => a.alert_id !== alert.alert_id)]);
      }
    },
    loadDashboard
  );

  return (
    <div className="min-h-screen flex flex-col bg-slate-50">
      <header className="bg-slate-900 text-white shadow-sm sticky top-0 z-20">
        <div className="max-w-6xl mx-auto px-4 py-3 flex flex-wrap items-center justify-between gap-3">
          <button onClick={() => setView({ page: 'dashboard' })} className="flex items-center gap-2.5 text-left">
            <span className="inline-flex h-8 w-8 items-center justify-center rounded-lg bg-indigo-500 font-black text-sm">
              Y
            </span>
            <div>
              <div className="font-bold text-sm leading-tight">LocalRTC Yatrika</div>
              <div className="text-[11px] text-slate-300 leading-tight">Real-Time Bus Information</div>
            </div>
          </button>

          <div className="flex items-center gap-3">
            <WSIndicator status={wsStatus} />
            <button
              onClick={() => setView({ page: view.page === 'admin' ? 'dashboard' : 'admin' })}
              className="text-xs font-medium px-3 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 border border-slate-700"
            >
              {view.page === 'admin' ? 'Passenger View' : 'Admin'}
            </button>
          </div>
        </div>
      </header>

      <main className="flex-1 max-w-6xl w-full mx-auto px-4 py-6">
        {view.page === 'route' && (
          <RouteDetails
            routeId={view.id}
            onBack={() => setView({ page: 'dashboard' })}
            onSelectStop={(id) => setView({ page: 'stop', id })}
          />
        )}

        {view.page === 'stop' && (
          <StopDetails
            stopId={view.id}
            onBack={() => setView({ page: 'dashboard' })}
            onSelectRoute={(id) => setView({ page: 'route', id })}
          />
        )}

        {view.page === 'admin' && <AdminPanel onBack={() => setView({ page: 'dashboard' })} />}

        {view.page === 'dashboard' && (
          <div className="space-y-6">
            <section className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
              <h1 className="text-xl font-bold text-slate-900">Find your RTC bus or stop</h1>
              <p className="text-sm text-slate-600 mt-1">
                Public transit lookup — no login required. Live GPS predictions are clearly separated from timetable estimates.
              </p>
              <div className="mt-4 flex gap-2">
                <input
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                  placeholder="Search routes (e.g. 25, Koti, Ameerpet) or stop names..."
                  className="flex-1 rounded-xl border border-slate-300 px-4 py-2.5 text-sm focus:outline-none focus:ring-2 focus:ring-indigo-500"
                />
                <button
                  onClick={loadDashboard}
                  className="px-4 py-2.5 rounded-xl bg-indigo-900 text-white text-sm font-medium hover:bg-indigo-800"
                >
                  Refresh
                </button>
              </div>
              {error && <div className="mt-3 text-sm text-rose-600">{error}</div>}
            </section>

            {alerts.length > 0 && (
              <section className="space-y-2">
                {alerts.slice(0, 3).map((a) => (
                  <div
                    key={a.alert_id}
                    className={`rounded-xl border p-3.5 text-sm ${
                      a.severity === 'severe'
                        ? 'bg-rose-50 border-rose-200 text-rose-900'
                        : a.severity === 'warning'
                        ? 'bg-amber-50 border-amber-200 text-amber-900'
                        : 'bg-sky-50 border-sky-200 text-sky-900'
                    }`}
                  >
                    <span className="font-semibold uppercase text-xs mr-2">[{a.severity}]</span>
                    <span className="font-semibold">{a.header}</span>
                    {a.route_id && <span className="ml-2 text-xs opacity-75">Route {a.route_id}</span>}
                    <p className="text-xs mt-1 opacity-90">{a.description}</p>
                  </div>
                ))}
              </section>
            )}

            <div className="grid gap-6 lg:grid-cols-3">
              {/* Routes */}
              <section className="lg:col-span-2 bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
                <div className="flex items-center justify-between mb-4">
                  <h2 className="text-base font-semibold text-slate-900">Routes ({routes.length})</h2>
                </div>
                {routes.length === 0 ? (
                  <p className="text-sm text-slate-500">
                    No routes found. Import a GTFS ZIP or CSV via the Admin console or CLI importer.
                  </p>
                ) : (
                  <div className="divide-y divide-slate-100">
                    {routes.map((r) => (
                      <button
                        key={r.route_id}
                        onClick={() => setView({ page: 'route', id: r.route_id })}
                        className="w-full py-3.5 flex flex-wrap items-center justify-between gap-3 text-left hover:bg-slate-50 px-2 -mx-2 rounded-lg transition"
                      >
                        <div className="flex items-center gap-3 min-w-0">
                          <span className="inline-flex items-center justify-center min-w-[2.75rem] px-2 py-1 rounded-lg bg-indigo-900 text-white font-bold text-sm">
                            {r.route_short_name}
                          </span>
                          <div className="min-w-0">
                            <div className="font-semibold text-slate-900 text-sm truncate">
                              {r.route_long_name}
                            </div>
                            <div className="text-xs text-slate-500">
                              {r.stop_count} stops · {r.active_vehicle_count} live buses · updated{' '}
                              {formatRelative(r.last_telemetry_update)}
                            </div>
                          </div>
                        </div>
                        <StatusPill status={r.service_status} />
                      </button>
                    ))}
                  </div>
                )}
              </section>

              {/* Stops + Recently Updated Vehicles */}
              <div className="space-y-6">
                <section className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
                  <h2 className="text-base font-semibold text-slate-900 mb-3">Stops ({stops.length})</h2>
                  {stops.length === 0 ? (
                    <p className="text-sm text-slate-500">No stops loaded yet.</p>
                  ) : (
                    <div className="space-y-2 max-h-72 overflow-y-auto pr-1">
                      {stops.slice(0, 20).map((s) => (
                        <button
                          key={s.stop_id}
                          onClick={() => setView({ page: 'stop', id: s.stop_id })}
                          className="w-full text-left p-2.5 rounded-lg border border-slate-100 hover:border-indigo-200 hover:bg-indigo-50/40 transition"
                        >
                          <div className="text-sm font-medium text-slate-900">{s.stop_name}</div>
                          <div className="text-xs text-slate-500">Code: {s.stop_code || s.stop_id}</div>
                        </button>
                      ))}
                    </div>
                  )}
                </section>

                <section className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
                  <h2 className="text-base font-semibold text-slate-900 mb-3">Recently Updated Vehicles</h2>
                  {vehicles.length === 0 ? (
                    <p className="text-sm text-slate-500">No recent vehicle telemetry.</p>
                  ) : (
                    <div className="space-y-2.5">
                      {vehicles.slice(0, 8).map((v) => (
                        <div key={v.vehicle_id} className="p-2.5 rounded-lg bg-slate-50 border border-slate-100 text-xs">
                          <div className="flex items-center justify-between">
                            <span className="font-semibold text-slate-900">{v.vehicle_id}</span>
                            <span className={v.is_stale ? 'text-amber-700 font-medium' : 'text-emerald-700 font-medium'}>
                              {v.is_stale ? 'Stale' : 'Live'}
                            </span>
                          </div>
                          <div className="text-slate-600 mt-0.5 flex justify-between">
                            <span>Route {v.route_id || 'Unassigned'}</span>
                            <span>{formatRelative(v.recorded_at)}</span>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </section>
              </div>
            </div>
          </div>
        )}
      </main>

      <footer className="border-t border-slate-200 bg-white py-4 text-center text-xs text-slate-500">
        LocalRTC Yatrika · Event-driven RTC tracking platform · PostgreSQL/PostGIS · Kafka · Redis · WebSockets
      </footer>
    </div>
  );
}
