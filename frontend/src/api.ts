import type {
  AdminStatus,
  ArrivalPrediction,
  ImportReport,
  LiveVehicleState,
  Paginated,
  RouteStopDTO,
  RouteSummary,
  ServiceAlert,
  StopDTO,
} from './types';

const API_BASE = (import.meta.env.VITE_API_BASE_URL as string | undefined) || '';

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, init);
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const err = await res.json();
      if (err?.message) msg = err.message;
    } catch {
      // ignore non-JSON error
    }
    throw new Error(msg);
  }
  return res.json() as Promise<T>;
}

export const api = {
  getRoutes: (q = '') =>
    request<Paginated<RouteSummary>>(`/api/v1/routes?q=${encodeURIComponent(q)}&limit=100`),
  getRoute: (id: string) => request<RouteSummary>(`/api/v1/routes/${encodeURIComponent(id)}`),
  getRouteStops: (id: string, dir = 0) =>
    request<{ route_id: string; direction_id: number; stops: RouteStopDTO[] }>(
      `/api/v1/routes/${encodeURIComponent(id)}/stops?direction_id=${dir}`
    ),
  getRouteVehicles: (id: string) =>
    request<{ route_id: string; vehicles: LiveVehicleState[]; as_of: string }>(
      `/api/v1/routes/${encodeURIComponent(id)}/vehicles`
    ),
  getRouteArrivals: (id: string) =>
    request<{ route_id: string; arrivals: ArrivalPrediction[]; as_of: string }>(
      `/api/v1/routes/${encodeURIComponent(id)}/arrivals`
    ),
  getStops: (q = '') =>
    request<Paginated<StopDTO>>(`/api/v1/stops?q=${encodeURIComponent(q)}&limit=100`),
  getStop: (id: string) =>
    request<{ stop: StopDTO; routes: RouteSummary[] }>(`/api/v1/stops/${encodeURIComponent(id)}`),
  getStopArrivals: (id: string) =>
    request<{ stop_id: string; arrivals: ArrivalPrediction[]; as_of: string }>(
      `/api/v1/stops/${encodeURIComponent(id)}/arrivals`
    ),
  getVehicles: () => request<Paginated<LiveVehicleState>>('/api/v1/vehicles?limit=100'),
  getAlerts: (routeId = '') =>
    request<{ alerts: ServiceAlert[] }>(
      `/api/v1/alerts${routeId ? `?route_id=${encodeURIComponent(routeId)}` : ''}`
    ),

  // Admin endpoints (key held only in memory)
  adminStatus: (key: string) =>
    request<AdminStatus>('/api/v1/admin/status', { headers: { 'X-Admin-Key': key } }),
  adminListDevices: (key: string) =>
    request<{ devices: Array<Record<string, unknown>> }>('/api/v1/admin/devices', {
      headers: { 'X-Admin-Key': key },
    }),
  adminListVehicles: (key: string) =>
    request<Paginated<Record<string, unknown>>>('/api/v1/admin/vehicles', {
      headers: { 'X-Admin-Key': key },
    }),
  adminRegisterVehicle: (
    key: string,
    body: { vehicle_id: string; fleet_number: string; registration_no?: string; label?: string }
  ) =>
    request('/api/v1/admin/vehicles', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Admin-Key': key },
      body: JSON.stringify(body),
    }),
  adminAssignVehicle: (key: string, vehicleId: string, routeId: string, directionId = 0) =>
    request(`/api/v1/admin/vehicles/${encodeURIComponent(vehicleId)}/assign`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Admin-Key': key },
      body: JSON.stringify({ route_id: routeId, direction_id: directionId }),
    }),
  adminCreateDevice: (key: string, vehicleId: string, label: string) =>
    request<{ credential: Record<string, unknown>; device_key: string; warning: string }>(
      '/api/v1/admin/devices',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Admin-Key': key },
        body: JSON.stringify({ vehicle_id: vehicleId, label }),
      }
    ),
  adminRevokeDevice: (key: string, credId: string) =>
    request(`/api/v1/admin/devices/${encodeURIComponent(credId)}/revoke`, {
      method: 'POST',
      headers: { 'X-Admin-Key': key },
    }),
  adminCreateAlert: (
    key: string,
    body: { route_id?: string; stop_id?: string; severity: string; header: string; description: string }
  ) =>
    request<ServiceAlert>('/api/v1/admin/service-alerts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Admin-Key': key },
      body: JSON.stringify(body),
    }),
  adminDeleteAlert: (key: string, alertId: string) =>
    request(`/api/v1/admin/service-alerts/${encodeURIComponent(alertId)}`, {
      method: 'DELETE',
      headers: { 'X-Admin-Key': key },
    }),
  adminImportGTFS: (key: string, file: File) => {
    const fd = new FormData();
    fd.append('file', file);
    return request<ImportReport>('/api/v1/admin/gtfs/import', {
      method: 'POST',
      headers: { 'X-Admin-Key': key },
      body: fd,
    });
  },
  adminImportCSV: (key: string, kind: string, file: File) => {
    const fd = new FormData();
    fd.append('kind', kind);
    fd.append('file', file);
    return request<ImportReport>('/api/v1/admin/csv/import', {
      method: 'POST',
      headers: { 'X-Admin-Key': key },
      body: fd,
    });
  },
};

export function resolveWSUrl(): string {
  const configured = import.meta.env.VITE_WS_URL as string | undefined;
  if (configured) return configured;
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${window.location.host}/ws`;
}

export function formatETA(seconds: number): string {
  if (seconds < 45) return 'Due';
  const mins = Math.round(seconds / 60);
  if (mins < 60) return `${mins} min`;
  const h = Math.floor(mins / 60);
  const m = mins % 60;
  return `${h}h ${m}m`;
}

export function formatRelative(iso?: string): string {
  if (!iso) return 'Never';
  const diffSec = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
  if (diffSec < 10) return 'just now';
  if (diffSec < 60) return `${diffSec}s ago`;
  const mins = Math.round(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.round(mins / 60);
  return `${hrs}h ago`;
}
