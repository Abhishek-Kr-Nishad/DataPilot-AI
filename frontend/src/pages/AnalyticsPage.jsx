import React, { useEffect, useMemo, useState } from "react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis
} from "recharts";
import { Coins, DollarSign, ShoppingBag, TrendingUp, Users } from "lucide-react";
import { api } from "../api/client";
import { EmptyState, ErrorBanner, KpiCard, LoadingPanel } from "../components/UiPrimitives";

function formatCurrency(value, currencyCode) {
  const numeric = Number(value || 0);
  if (!currencyCode || currencyCode === "UNKNOWN") {
    return numeric.toLocaleString(undefined, {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2
    });
  }
  try {
    return new Intl.NumberFormat("en-US", {
      style: "currency",
      currency: currencyCode,
      minimumFractionDigits: 2,
      maximumFractionDigits: 2
    }).format(numeric);
  } catch {
    return `${currencyCode} ${numeric.toFixed(2)}`;
  }
}

export function AnalyticsPage({ selectedRunId, refreshToken }) {
  const [summary, setSummary] = useState(null);
  const [activeCurrency, setActiveCurrency] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await api.getAnalyticsSummary(selectedRunId);
      setSummary(data);
    } catch (err) {
      setError(err.message || "Failed to load Gold analytics summary.");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    load();
  }, [selectedRunId, refreshToken]);

  const currencies = summary?.currencies || [];

  useEffect(() => {
    if (currencies.length > 0 && !currencies.includes(activeCurrency)) {
      setActiveCurrency(summary?.primary_currency || currencies[0]);
    } else if (currencies.length === 0) {
      setActiveCurrency("");
    }
  }, [summary, currencies, activeCurrency]);

  const activeCurrencyBucket = useMemo(() => {
    const totals = summary?.currency_totals || [];
    return totals.find((c) => c.currency === activeCurrency) || totals[0] || null;
  }, [summary, activeCurrency]);

  const dailyForCurrency = useMemo(() => {
    const rows = summary?.daily_revenue || [];
    if (!activeCurrency) return rows;
    return rows.filter((r) => String(r.currency || "").toUpperCase() === activeCurrency);
  }, [summary, activeCurrency]);

  const categoryForCurrency = useMemo(() => {
    const rows = summary?.category_performance || [];
    if (!activeCurrency) return rows;
    return rows.filter((r) => String(r.currency || "").toUpperCase() === activeCurrency);
  }, [summary, activeCurrency]);

  if (loading) return <LoadingPanel message="Loading Gold layer analytics..." />;

  if (!summary?.has_data && !error) {
    return (
      <EmptyState
        title="No Gold Analytics Available"
        description="Execute a clean pipeline run that passes the data quality gate to materialize Gold daily revenue, category performance, regional sales, and customer LTV tables."
      />
    );
  }

  if (error && !summary?.has_data) {
    return (
      <div className="space-y-6">
        <h2 className="text-xl font-bold text-white">Gold Layer Analytics</h2>
        <ErrorBanner error={error} onRetry={load} />
      </div>
    );
  }

  const displayCurrency = activeCurrencyBucket?.currency || activeCurrency || "USD";

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-xl font-bold text-white">Gold Layer Analytics</h2>
          <p className="text-sm text-slate-400">
            Recognized revenue (excluding CANCELLED & RETURNED) grouped separately by currency for{" "}
            <span className="font-mono text-sky-300">{summary.run_id}</span>
          </p>
        </div>

        {currencies.length > 0 && (
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="mr-1 text-xs text-slate-400">Chart Currency:</span>
            {currencies.map((curr) => (
              <button
                key={curr}
                onClick={() => setActiveCurrency(curr)}
                className={`rounded-lg px-3 py-1 text-xs font-semibold transition ${
                  displayCurrency === curr
                    ? "bg-sky-600 text-white"
                    : "border border-slate-700 bg-slate-900 text-slate-300 hover:bg-slate-800"
                }`}
              >
                {curr}
              </button>
            ))}
          </div>
        )}
      </div>

      <ErrorBanner error={error} onRetry={load} />

      {summary.multi_currency && (
        <div className="flex items-center gap-2 rounded-xl border border-sky-500/30 bg-sky-950/25 px-4 py-2.5 text-xs text-sky-200">
          <Coins className="h-4 w-4 shrink-0" />
          Multi-currency dataset detected ({currencies.join(", ")}). Metrics below are reported separately per currency with zero cross-currency summation or FX conversion.
        </div>
      )}

      {(summary.currency_totals || []).length > 0 && (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-4">
          {summary.currency_totals.map((ct) => (
            <div
              key={ct.currency}
              onClick={() => setActiveCurrency(ct.currency)}
              className={`cursor-pointer rounded-xl border p-4 transition ${
                displayCurrency === ct.currency
                  ? "border-sky-500/60 bg-slate-900"
                  : "border-slate-800 bg-slate-900/60 hover:border-slate-700"
              }`}
            >
              <div className="flex items-center justify-between">
                <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-xs font-bold text-sky-300">
                  {ct.currency}
                </span>
                <span className="text-[11px] text-slate-400">
                  {ct.recognized_orders} active · {ct.cancelled_or_returned_orders} excl.
                </span>
              </div>
              <div className="mt-2 text-xl font-bold text-emerald-300">
                {formatCurrency(ct.net_revenue, ct.currency)}
              </div>
              <div className="mt-1 text-xs text-slate-400">
                Gross {formatCurrency(ct.gross_revenue, ct.currency)} · AOV{" "}
                {formatCurrency(ct.avg_order_value, ct.currency)}
              </div>
            </div>
          ))}
        </div>
      )}

      {activeCurrencyBucket && (
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
          <KpiCard
            title={`Gross Revenue (${displayCurrency})`}
            value={formatCurrency(activeCurrencyBucket.gross_revenue, displayCurrency)}
            subtitle={`${activeCurrencyBucket.recognized_orders} recognized orders`}
            icon={DollarSign}
            accent="text-sky-400"
          />
          <KpiCard
            title={`Net Revenue (${displayCurrency})`}
            value={formatCurrency(activeCurrencyBucket.net_revenue, displayCurrency)}
            subtitle="Excludes CANCELLED & RETURNED"
            icon={TrendingUp}
            accent="text-emerald-400"
          />
          <KpiCard
            title={`Discounts (${displayCurrency})`}
            value={formatCurrency(activeCurrencyBucket.total_discounts, displayCurrency)}
            subtitle={`${activeCurrencyBucket.total_units} recognized units`}
            icon={ShoppingBag}
            accent="text-amber-400"
          />
          <KpiCard
            title={`Avg Order Value (${displayCurrency})`}
            value={formatCurrency(activeCurrencyBucket.avg_order_value, displayCurrency)}
            subtitle={`${activeCurrencyBucket.cancelled_or_returned_orders} cancelled/returned excluded`}
            icon={Users}
            accent="text-indigo-400"
          />
        </div>
      )}

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h3 className="mb-4 text-sm font-semibold text-white">
            Daily Recognized Revenue ({displayCurrency})
          </h3>
          <div className="h-72">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={dailyForCurrency}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="order_date" stroke="#94a3b8" fontSize={11} />
                <YAxis stroke="#94a3b8" fontSize={11} />
                <Tooltip
                  formatter={(v) => formatCurrency(v, displayCurrency)}
                  contentStyle={{ backgroundColor: "#0f172a", borderColor: "#334155" }}
                />
                <Area
                  type="monotone"
                  dataKey="net_revenue"
                  name={`Net Revenue (${displayCurrency})`}
                  stroke="#10b981"
                  fill="#10b981"
                  fillOpacity={0.2}
                />
                <Area
                  type="monotone"
                  dataKey="gross_revenue"
                  name={`Gross Revenue (${displayCurrency})`}
                  stroke="#38bdf8"
                  fill="#38bdf8"
                  fillOpacity={0.12}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h3 className="mb-4 text-sm font-semibold text-white">
            Net Revenue by Category ({displayCurrency})
          </h3>
          <div className="h-72">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={categoryForCurrency}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                <XAxis dataKey="category" stroke="#94a3b8" fontSize={11} />
                <YAxis stroke="#94a3b8" fontSize={11} />
                <Tooltip
                  formatter={(v) => formatCurrency(v, displayCurrency)}
                  contentStyle={{ backgroundColor: "#0f172a", borderColor: "#334155" }}
                />
                <Bar
                  dataKey="net_revenue"
                  name={`Net Revenue (${displayCurrency})`}
                  fill="#38bdf8"
                  radius={[4, 4, 0, 0]}
                />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h3 className="mb-3 text-sm font-semibold text-white">Regional Sales Breakdown</h3>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Region</th>
                  <th className="py-2 pr-3">Country / Currency</th>
                  <th className="py-2 pr-3">Orders</th>
                  <th className="py-2">Net Revenue</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {summary.regional_sales.map((r, i) => (
                  <tr key={`${r.region}-${r.country}-${r.currency}-${i}`}>
                    <td className="py-2 pr-3 text-slate-200">{r.region}</td>
                    <td className="py-2 pr-3 text-slate-400">
                      {r.country} ({r.currency})
                    </td>
                    <td className="py-2 pr-3 text-slate-300">{r.total_orders}</td>
                    <td className="py-2 font-semibold text-emerald-300">
                      {formatCurrency(r.net_revenue, r.currency)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h3 className="mb-3 text-sm font-semibold text-white">
            Top Customers by Currency (LTV Summary)
          </h3>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Customer ID</th>
                  <th className="py-2 pr-3">Currency</th>
                  <th className="py-2 pr-3">Orders</th>
                  <th className="py-2 pr-3">Units</th>
                  <th className="py-2">Lifetime Spend</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {summary.top_customers.slice(0, 15).map((c) => (
                  <tr key={`${c.customer_id}-${c.currency}`}>
                    <td className="py-2 pr-3 font-mono text-sky-300">{c.customer_id}</td>
                    <td className="py-2 pr-3 font-mono text-slate-400">{c.currency}</td>
                    <td className="py-2 pr-3 text-slate-300">{c.order_count}</td>
                    <td className="py-2 pr-3 text-slate-300">{c.total_units}</td>
                    <td className="py-2 font-semibold text-emerald-300">
                      {formatCurrency(c.lifetime_net_spend, c.currency)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
}
