import React from 'react';
import type { ArrivalPrediction, ServiceStatus } from '../types';

export function StatusPill({ status }: { status: ServiceStatus }) {
  const styles: Record<ServiceStatus, string> = {
    ACTIVE: 'bg-emerald-100 text-emerald-800 border-emerald-200',
    LIMITED_SERVICE: 'bg-amber-100 text-amber-800 border-amber-200',
    NO_LIVE_DATA: 'bg-slate-100 text-slate-700 border-slate-300',
    NO_SCHEDULED_SERVICE: 'bg-rose-50 text-rose-700 border-rose-200',
  };
  const labels: Record<ServiceStatus, string> = {
    ACTIVE: 'Active Live',
    LIMITED_SERVICE: 'Limited Service',
    NO_LIVE_DATA: 'Scheduled · No Live GPS',
    NO_SCHEDULED_SERVICE: 'No Scheduled Service',
  };
  return (
    <span className={`inline-flex items-center px-2 py-0.5 rounded-full text-xs font-medium border ${styles[status]}`}>
      {labels[status]}
    </span>
  );
}

export function SourceBadge({ pred }: { pred: ArrivalPrediction }) {
  if (pred.source === 'live_gps') {
    const isSim = pred.telemetry_source === 'simulator';
    return (
      <span className="inline-flex items-center gap-1">
        <span className="px-1.5 py-0.5 rounded text-[10px] font-semibold uppercase tracking-wide bg-emerald-50 text-emerald-700 border border-emerald-200">
          Live GPS
        </span>
        {isSim && (
          <span className="px-1.5 py-0.5 rounded text-[10px] font-semibold uppercase tracking-wide bg-purple-50 text-purple-700 border border-purple-200">
            Simulator
          </span>
        )}
      </span>
    );
  }
  return (
    <span className="px-1.5 py-0.5 rounded text-[10px] font-semibold uppercase tracking-wide bg-slate-100 text-slate-600 border border-slate-200">
      Schedule Est.
    </span>
  );
}

export function ConfidenceBadge({ confidence }: { confidence: 'high' | 'medium' | 'low' }) {
  const cls =
    confidence === 'high'
      ? 'text-emerald-700'
      : confidence === 'medium'
      ? 'text-amber-700'
      : 'text-slate-500';
  return <span className={`text-[11px] font-medium capitalize ${cls}`}>{confidence} conf.</span>;
}

export function WSIndicator({ status }: { status: 'connected' | 'reconnecting' | 'disconnected' }) {
  const dot =
    status === 'connected'
      ? 'bg-emerald-400'
      : status === 'reconnecting'
      ? 'bg-amber-400 animate-pulse'
      : 'bg-rose-400';
  const label =
    status === 'connected' ? 'Live Connected' : status === 'reconnecting' ? 'Reconnecting...' : 'Offline';
  return (
    <span className="inline-flex items-center gap-1.5 text-xs text-slate-200 bg-slate-800 px-2.5 py-1 rounded-full">
      <span className={`w-2 h-2 rounded-full ${dot}`} />
      {label}
    </span>
  );
}
