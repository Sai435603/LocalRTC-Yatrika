import React, { useState } from 'react';
import { api } from '../api';
import type { AdminStatus, ImportReport } from '../types';

export function AdminPanel({ onBack }: { onBack: () => void }) {
  const [adminKey, setAdminKey] = useState('');
  const [authed, setAuthed] = useState(false);
  const [status, setStatus] = useState<AdminStatus | null>(null);
  const [devices, setDevices] = useState<Array<Record<string, unknown>>>([]);
  const [msg, setMsg] = useState<string | null>(null);
  const [err, setErr] = useState<string | null>(null);

  // Forms
  const [vehId, setVehId] = useState('BUS_102');
  const [fleetNo, setFleetNo] = useState('102');
  const [assignRoute, setAssignRoute] = useState('RTC_25');
  const [devVehId, setDevVehId] = useState('BUS_102');
  const [devLabel, setDevLabel] = useState('Primary GPS Unit');
  const [newDeviceKey, setNewDeviceKey] = useState<string | null>(null);

  const [alertRoute, setAlertRoute] = useState('');
  const [alertSeverity, setAlertSeverity] = useState('warning');
  const [alertHeader, setAlertHeader] = useState('');
  const [alertDesc, setAlertDesc] = useState('');

  const [csvKind, setCsvKind] = useState('routes');
  const [report, setReport] = useState<ImportReport | null>(null);

  const refresh = async (key: string) => {
    const [st, dev] = await Promise.all([api.adminStatus(key), api.adminListDevices(key)]);
    setStatus(st);
    setDevices(dev.devices || []);
    setAuthed(true);
    setErr(null);
  };

  const handleLogin = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      await refresh(adminKey);
    } catch (error) {
      setAuthed(false);
      setErr(error instanceof Error ? error.message : 'Authentication failed');
    }
  };

  const handleRegisterVehicle = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      await api.adminRegisterVehicle(adminKey, { vehicle_id: vehId, fleet_number: fleetNo });
      if (assignRoute) {
        await api.adminAssignVehicle(adminKey, vehId, assignRoute, 0);
      }
      setMsg(`Vehicle ${vehId} registered${assignRoute ? ` and assigned to ${assignRoute}` : ''}.`);
      setErr(null);
      await refresh(adminKey);
    } catch (error) {
      setErr(error instanceof Error ? error.message : 'Failed to register vehicle');
    }
  };

  const handleCreateDevice = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      const res = await api.adminCreateDevice(adminKey, devVehId, devLabel);
      setNewDeviceKey(res.device_key);
      setMsg('Device credential created. Copy the key below — it will not be shown again.');
      setErr(null);
      await refresh(adminKey);
    } catch (error) {
      setErr(error instanceof Error ? error.message : 'Failed to create device credential');
    }
  };

  const handleRevoke = async (credId: string) => {
    try {
      await api.adminRevokeDevice(adminKey, credId);
      setMsg(`Revoked credential ${credId}.`);
      await refresh(adminKey);
    } catch (error) {
      setErr(error instanceof Error ? error.message : 'Failed to revoke credential');
    }
  };

  const handleCreateAlert = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      await api.adminCreateAlert(adminKey, {
        route_id: alertRoute || undefined,
        severity: alertSeverity,
        header: alertHeader,
        description: alertDesc,
      });
      setAlertHeader('');
      setAlertDesc('');
      setMsg('Service alert published.');
      await refresh(adminKey);
    } catch (error) {
      setErr(error instanceof Error ? error.message : 'Failed to publish alert');
    }
  };

  const handleGTFSUpload = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    try {
      const rep = await api.adminImportGTFS(adminKey, file);
      setReport(rep);
      setMsg('GTFS ZIP import completed.');
      await refresh(adminKey);
    } catch (error) {
      setErr(error instanceof Error ? error.message : 'GTFS import failed');
    }
  };

  const handleCSVUpload = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    try {
      const rep = await api.adminImportCSV(adminKey, csvKind, file);
      setReport(rep);
      setMsg(`CSV (${csvKind}) import completed.`);
      await refresh(adminKey);
    } catch (error) {
      setErr(error instanceof Error ? error.message : 'CSV import failed');
    }
  };

  return (
    <div className="space-y-6">
      <button onClick={onBack} className="text-sm font-medium text-indigo-700 hover:underline">
        ← Back to passenger dashboard
      </button>

      <div className="bg-white rounded-2xl border border-slate-200 p-5 shadow-sm">
        <h1 className="text-xl font-bold text-slate-900">Operations & Admin Console</h1>
        <p className="text-xs text-slate-500 mt-1">
          Restricted area. Public passenger endpoints never require authentication.
        </p>

        {!authed && (
          <form onSubmit={handleLogin} className="mt-4 flex flex-wrap gap-2">
            <input
              type="password"
              value={adminKey}
              onChange={(e) => setAdminKey(e.target.value)}
              placeholder="Enter Admin API Key (X-Admin-Key)"
              className="flex-1 min-w-[240px] rounded-lg border border-slate-300 px-3 py-2 text-sm"
            />
            <button type="submit" className="px-4 py-2 rounded-lg bg-indigo-900 text-white text-sm font-medium">
              Authenticate
            </button>
          </form>
        )}

        {err && <div className="mt-3 p-3 rounded-lg bg-rose-50 text-rose-700 border border-rose-200 text-sm">{err}</div>}
        {msg && <div className="mt-3 p-3 rounded-lg bg-emerald-50 text-emerald-800 border border-emerald-200 text-sm">{msg}</div>}
        {newDeviceKey && (
          <div className="mt-3 p-3 rounded-lg bg-amber-50 border border-amber-300 text-xs break-all">
            <div className="font-bold text-amber-900">One-Time Device Key (save securely):</div>
            <code className="block mt-1 font-mono text-slate-900">{newDeviceKey}</code>
          </div>
        )}
      </div>

      {authed && status && (
        <>
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
            {[
              ['Routes', status.routes],
              ['Stops', status.stops],
              ['Live Vehicles', status.active_live_vehicles],
              ['Stale Vehicles', status.stale_vehicles],
              ['Registered Buses', status.registered_vehicles],
              ['Active Devices', status.active_devices],
              ['Telemetry (5m)', status.telemetry_last_5m],
              ['Telemetry (1h)', status.telemetry_last_hour],
            ].map(([label, val]) => (
              <div key={String(label)} className="bg-white rounded-xl border border-slate-200 p-4">
                <div className="text-xs text-slate-500">{label}</div>
                <div className="text-2xl font-bold text-indigo-900 mt-1">{val}</div>
              </div>
            ))}
          </div>

          <div className="grid gap-6 md:grid-cols-2">
            <form onSubmit={handleRegisterVehicle} className="bg-white rounded-2xl border border-slate-200 p-5 space-y-3">
              <h2 className="font-semibold text-slate-900">Register & Assign Vehicle</h2>
              <input value={vehId} onChange={(e) => setVehId(e.target.value)} placeholder="Vehicle ID (e.g. BUS_102)" className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <input value={fleetNo} onChange={(e) => setFleetNo(e.target.value)} placeholder="Fleet Number" className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <input value={assignRoute} onChange={(e) => setAssignRoute(e.target.value)} placeholder="Assign Route ID (optional)" className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <button type="submit" className="px-4 py-2 rounded-lg bg-indigo-700 text-white text-sm font-medium">
                Save Vehicle
              </button>
            </form>

            <form onSubmit={handleCreateDevice} className="bg-white rounded-2xl border border-slate-200 p-5 space-y-3">
              <h2 className="font-semibold text-slate-900">Issue GPS Device Credential</h2>
              <input value={devVehId} onChange={(e) => setDevVehId(e.target.value)} placeholder="Vehicle ID" className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <input value={devLabel} onChange={(e) => setDevLabel(e.target.value)} placeholder="Device Label" className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <button type="submit" className="px-4 py-2 rounded-lg bg-indigo-700 text-white text-sm font-medium">
                Generate Key
              </button>
            </form>

            <div className="bg-white rounded-2xl border border-slate-200 p-5 space-y-3">
              <h2 className="font-semibold text-slate-900">Import Transit Data</h2>
              <div>
                <label className="block text-xs font-medium text-slate-600 mb-1">GTFS Static ZIP</label>
                <input type="file" accept=".zip" onChange={handleGTFSUpload} className="text-xs" />
              </div>
              <div className="pt-2 border-t border-slate-100">
                <label className="block text-xs font-medium text-slate-600 mb-1">Standalone CSV</label>
                <div className="flex items-center gap-2">
                  <select value={csvKind} onChange={(e) => setCsvKind(e.target.value)} className="rounded border border-slate-300 px-2 py-1 text-xs">
                    <option value="routes">routes</option>
                    <option value="stops">stops</option>
                    <option value="route_stops">route_stops</option>
                    <option value="schedules">schedules</option>
                  </select>
                  <input type="file" accept=".csv" onChange={handleCSVUpload} className="text-xs" />
                </div>
              </div>
              {report && (
                <pre className="mt-2 p-2 rounded bg-slate-50 border border-slate-200 text-[11px] overflow-auto max-h-40">
                  {JSON.stringify(report, null, 2)}
                </pre>
              )}
            </div>

            <form onSubmit={handleCreateAlert} className="bg-white rounded-2xl border border-slate-200 p-5 space-y-3">
              <h2 className="font-semibold text-slate-900">Publish Service Alert</h2>
              <div className="flex gap-2">
                <input value={alertRoute} onChange={(e) => setAlertRoute(e.target.value)} placeholder="Route ID (optional)" className="flex-1 rounded-lg border border-slate-300 px-3 py-2 text-sm" />
                <select value={alertSeverity} onChange={(e) => setAlertSeverity(e.target.value)} className="rounded-lg border border-slate-300 px-2 py-2 text-sm">
                  <option value="info">info</option>
                  <option value="warning">warning</option>
                  <option value="severe">severe</option>
                </select>
              </div>
              <input value={alertHeader} onChange={(e) => setAlertHeader(e.target.value)} placeholder="Alert Header" className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <textarea value={alertDesc} onChange={(e) => setAlertDesc(e.target.value)} placeholder="Description" rows={2} className="w-full rounded-lg border border-slate-300 px-3 py-2 text-sm" />
              <button type="submit" className="px-4 py-2 rounded-lg bg-amber-600 text-white text-sm font-medium">
                Publish Alert
              </button>
            </form>
          </div>

          <div className="bg-white rounded-2xl border border-slate-200 p-5">
            <h2 className="font-semibold text-slate-900 mb-3">Issued Device Credentials</h2>
            <div className="overflow-x-auto">
              <table className="w-full text-xs text-left">
                <thead className="text-slate-500 border-b border-slate-200">
                  <tr>
                    <th className="py-2 pr-3">ID</th>
                    <th className="py-2 pr-3">Vehicle</th>
                    <th className="py-2 pr-3">Prefix</th>
                    <th className="py-2 pr-3">Label</th>
                    <th className="py-2 pr-3">Status</th>
                    <th className="py-2">Action</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {devices.map((d) => {
                    const id = String(d.credential_id);
                    const revoked = Boolean(d.is_revoked);
                    return (
                      <tr key={id}>
                        <td className="py-2 pr-3 font-mono">{id}</td>
                        <td className="py-2 pr-3 font-medium">{String(d.vehicle_id)}</td>
                        <td className="py-2 pr-3 font-mono">{String(d.key_prefix)}…</td>
                        <td className="py-2 pr-3">{String(d.label || '')}</td>
                        <td className="py-2 pr-3">{revoked ? 'Revoked' : 'Active'}</td>
                        <td className="py-2">
                          {!revoked && (
                            <button onClick={() => handleRevoke(id)} className="text-rose-600 hover:underline font-medium">
                              Revoke
                            </button>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
