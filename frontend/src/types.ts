export type ServiceStatus =
  | 'ACTIVE'
  | 'LIMITED_SERVICE'
  | 'NO_LIVE_DATA'
  | 'NO_SCHEDULED_SERVICE';

export interface RouteSummary {
  route_id: string;
  agency_id: string;
  route_short_name: string;
  route_long_name: string;
  origin: string;
  destination: string;
  route_type: number;
  color?: string;
  service_status: ServiceStatus;
  active_vehicle_count: number;
  stale_vehicle_count: number;
  scheduled_trip_count: number;
  stop_count: number;
  last_telemetry_update?: string;
}

export interface StopDTO {
  stop_id: string;
  stop_code?: string;
  stop_name: string;
  latitude: number;
  longitude: number;
  zone_id?: string;
  distance_meters?: number;
}

export interface RouteStopDTO {
  route_id: string;
  direction_id: number;
  stop_sequence: number;
  stop_id: string;
  stop_code?: string;
  stop_name: string;
  latitude: number;
  longitude: number;
  shape_dist_traveled?: number;
}

export interface LiveVehicleState {
  vehicle_id: string;
  route_id?: string;
  trip_id?: string;
  direction_id: number;
  latitude: number;
  longitude: number;
  speed_mps: number;
  speed_kmh: number;
  heading: number;
  recorded_at: string;
  updated_at: string;
  status: string;
  is_stale: boolean;
  is_anomaly: boolean;
  anomaly_reason?: string;
  source: string;
}

export interface ArrivalPrediction {
  stop_id: string;
  stop_name?: string;
  vehicle_id?: string;
  route_id: string;
  route_short_name?: string;
  trip_id?: string;
  eta_seconds: number;
  distance_meters?: number;
  confidence: 'high' | 'medium' | 'low';
  source: 'live_gps' | 'schedule';
  telemetry_source?: string;
  updated_at: string;
  arrival_time?: string;
}

export interface ServiceAlert {
  alert_id: string;
  route_id?: string;
  stop_id?: string;
  severity: 'info' | 'warning' | 'severe';
  header: string;
  description: string;
  starts_at: string;
  ends_at?: string;
  is_active: boolean;
  source: string;
  created_at: string;
}

export interface Paginated<T> {
  items: T[];
  total: number;
  limit: number;
  offset: number;
}

export interface AdminStatus {
  routes: number;
  stops: number;
  registered_vehicles: number;
  active_devices: number;
  active_live_vehicles: number;
  stale_vehicles: number;
  telemetry_last_5m: number;
  telemetry_last_hour: number;
  active_alerts: number;
  stale_threshold_sec: number;
  generated_at: string;
}

export interface ImportReport {
  source: string;
  agencies: number;
  routes: number;
  stops: number;
  calendars: number;
  calendar_dates: number;
  shapes: number;
  shape_points: number;
  trips: number;
  stop_times: number;
  route_stops: number;
  skipped_records: number;
  errors?: Array<{ file: string; row: number; reason: string }>;
  duration_ms: number;
}
