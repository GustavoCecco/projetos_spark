# ==============================================================================
# FASE 2 - INFRAESTRUTURA PARA GESTÃO DE DADOS (PUCRS)
# Script 05: Geração de Gráficos Analíticos (Alta Resolução) para o Relatório
# ==============================================================================

import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

BASE_DIR = Path(__file__).resolve().parent.parent
OUT_DIR = BASE_DIR / "output"
FIG_DIR = OUT_DIR / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)

# Paleta alinhada ao template PUCRS Online (#4664BE azul institucional)
BLUE_MAIN = "#2B4C8C"
BLUE_LIGHT = "#5C85D6"
TEAL = "#1F8A70"
AMBER = "#E08E2B"
RED = "#C84B31"
GRAY = "#5A6577"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 9.5,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.labelsize": 9.5,
    "axes.edgecolor": "#CBD5E1",
    "axes.linewidth": 0.8,
    "grid.color": "#E2E8F0",
    "grid.linestyle": "--",
    "grid.linewidth": 0.6,
})


def main():
    p1 = json.loads((OUT_DIR / "phase1_query_results.json").read_text(encoding="utf-8"))
    p2 = json.loads((OUT_DIR / "phase2_query_results.json").read_text(encoding="utf-8"))

    # ------------------------------------------------------------------
    # FIGURA 1: Top 12 Companhias Aéreas por ASK (Milhões) + Acumulado
    # ------------------------------------------------------------------
    top12 = p1["q1_airlines_ask"]["top15"][:12]
    names = [f"{r['airline_name'][:20]} ({r['iata']})" for r in top12]
    asks = [r["total_ask_millions"] for r in top12]
    cums = [r["cum_ask_share_pct"] for r in top12]

    fig, ax1 = plt.subplots(figsize=(9.6, 4.7), dpi=220)
    x = np.arange(len(names))
    bars = ax1.bar(x, asks, color=BLUE_MAIN, alpha=0.9, width=0.62, label="ASK Total (Milhões)")
    ax1.set_ylabel("ASK — Assentos-Quilômetro Ofertados (Milhões)", color=BLUE_MAIN, fontweight="bold")
    ax1.set_ylim(0, max(asks) * 1.24)
    ax1.set_xticks(x)
    ax1.set_xticklabels(names, rotation=32, ha="right", fontsize=8.5)
    ax1.grid(axis="y", zorder=0)
    ax1.set_axisbelow(True)

    for b, val in zip(bars, asks):
        ax1.text(b.get_x() + b.get_width() / 2, val + max(asks) * 0.018, f"{val:,.0f}",
                 ha="center", va="bottom", fontsize=7.5, color="#1E293B", fontweight="bold")

    ax2 = ax1.twinx()
    ax2.plot(x, cums, color=AMBER, marker="o", linewidth=2.0, markersize=5, label="% Acumulado Global")
    ax2.set_ylabel("Participação Acumulada no ASK Global (%)", color=AMBER, fontweight="bold")
    ax2.set_ylim(0, max(cums) * 1.55)

    ax1.set_title("Fase 1 — Consulta 1: Top 12 Companhias Aéreas por Oferta ASK e Concentração Acumulada", pad=22)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper center", bbox_to_anchor=(0.5, 1.09),
               ncol=2, frameon=True, fontsize=8.5)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig1_phase1_airlines_ask.png", dpi=220)
    plt.close(fig)

    # ------------------------------------------------------------------
    # FIGURA 2: Painel Duplo — Série Diária (Q2) + Curva ABC Reservas (Q3)
    # ------------------------------------------------------------------
    daily = p1["q2_temporal_and_hubs"]["daily_series"]
    dates = [r["flight_date"][5:] for r in daily]
    d_flights = [r["daily_flights"] for r in daily]
    ma3 = [r["ma3_flights"] for r in daily]

    abc = p1["q3_bookings_pareto"]["abc_summary"]
    abc_labels = [r["abc_class"].split(" ")[0] + "\n" + " ".join(r["abc_class"].split(" ")[1:]) for r in abc]
    abc_flights = [r["num_flights"] for r in abc]
    abc_rev_m = [r["class_revenue"] / 1_000_000.0 for r in abc]

    fig, (ax_l, ax_r) = plt.subplots(1, 2, figsize=(10.8, 4.3), dpi=220)

    # Esquerda: Série diária + MA3
    xd = np.arange(len(dates))
    ax_l.bar(xd, d_flights, color=BLUE_LIGHT, alpha=0.65, width=0.68, label="Voos/dia")
    ax_l.plot(xd, ma3, color=BLUE_MAIN, marker="o", linewidth=2.2, markersize=4, label="Média Móvel (3 dias)")
    ax_l.set_xticks(xd[::2])
    ax_l.set_xticklabels(dates[::2], rotation=35, ha="right", fontsize=8)
    ax_l.set_ylim(0, max(d_flights) * 1.12)
    ax_l.set_ylabel("Quantidade de Voos")
    ax_l.set_title("Consulta 2: Volume Diário e Média Móvel (Jun/2015)", fontsize=9.8)
    ax_l.grid(axis="y")
    ax_l.set_axisbelow(True)
    ax_l.legend(fontsize=8, loc="lower left")

    # Direita: Curva ABC (Voos vs Receita em milhões)
    xa = np.arange(len(abc_labels))
    w = 0.36
    b1 = ax_r.bar(xa - w / 2, abc_rev_m, width=w, color=TEAL, label="Receita (US$ Milhões)")
    ax_r.set_ylabel("Receita Total da Classe (US$ Milhões)", color=TEAL, fontweight="bold")
    ax_r.set_ylim(0, max(abc_rev_m) * 1.18)
    ax_r.set_xticks(xa)
    ax_r.set_xticklabels(abc_labels, fontsize=8)
    ax_r.grid(axis="y")
    ax_r.set_axisbelow(True)
    for b, v in zip(b1, abc_rev_m):
        ax_r.text(b.get_x() + b.get_width() / 2, v + max(abc_rev_m) * 0.02, f"${v:.2f}M",
                  ha="center", va="bottom", fontsize=7.5, fontweight="bold", color=TEAL)

    ax_r2 = ax_r.twinx()
    b2 = ax_r2.bar(xa + w / 2, abc_flights, width=w, color=AMBER, alpha=0.85, label="Qtd. Voos")
    ax_r2.set_ylabel("Quantidade de Voos na Classe", color=AMBER, fontweight="bold")
    ax_r2.set_ylim(0, max(abc_flights) * 1.18)
    for b, v in zip(b2, abc_flights):
        ax_r2.text(b.get_x() + b.get_width() / 2, v + max(abc_flights) * 0.02, f"{v}",
                   ha="center", va="bottom", fontsize=7.5, fontweight="bold", color="#9A5B13")

    ax_r.set_title("Consulta 3: Curva ABC de Receita (AIR_BOOKINGS)", fontsize=9.8)
    l1, lb1 = ax_r.get_legend_handles_labels()
    l2, lb2 = ax_r2.get_legend_handles_labels()
    ax_r.legend(l1 + l2, lb1 + lb2, fontsize=7.8, loc="upper right")

    fig.tight_layout(w_pad=2.4)
    fig.savefig(FIG_DIR / "fig2_phase1_temporal_bookings.png", dpi=220)
    plt.close(fig)

    # ------------------------------------------------------------------
    # FIGURA 3: Infraestrutura Aeroportuária Global OurAirports por Continente
    # ------------------------------------------------------------------
    cont_map = {
        "NA": "América do Norte",
        "EU": "Europa",
        "SA": "América do Sul",
        "AS": "Ásia",
        "OC": "Oceania",
        "AF": "África",
        "AN": "Antártida",
    }
    cont_rows = [r for r in p2["q1_global_infrastructure"]["by_continent"] if r["continent"] != "AN"]
    c_names = [cont_map.get(r["continent"], r["continent"]) for r in cont_rows]
    c_ap = [r["total_active_airports"] for r in cont_rows]
    c_paved = [r["pct_paved_runways"] or 0 for r in cont_rows]
    c_light = [r["pct_lighted_runways"] or 0 for r in cont_rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.6, 4.1), dpi=220)

    yc = np.arange(len(c_names))
    bars = ax1.barh(yc, c_ap, color=BLUE_MAIN, height=0.6)
    ax1.set_yticks(yc)
    ax1.set_yticklabels(c_names, fontsize=8.8)
    ax1.invert_yaxis()
    ax1.set_xlabel("Aeródromos Ativos Cadastrados")
    ax1.set_title("Nova Base (Q1): Aeródromos Ativos por Continente", fontsize=9.8)
    ax1.grid(axis="x")
    ax1.set_axisbelow(True)
    for b, v in zip(bars, c_ap):
        ax1.text(v + max(c_ap) * 0.015, b.get_y() + b.get_height() / 2, f"{v:,}",
                 va="center", fontsize=8, fontweight="bold")
    ax1.set_xlim(0, max(c_ap) * 1.20)

    w = 0.35
    ax2.barh(yc - w / 2, c_paved, height=w, color=TEAL, label="% Pistas Pavimentadas")
    ax2.barh(yc + w / 2, c_light, height=w, color=AMBER, label="% Pistas Iluminadas")
    ax2.set_yticks(yc)
    ax2.set_yticklabels(c_names, fontsize=8.8)
    ax2.invert_yaxis()
    ax2.set_xlabel("Cobertura sobre Pistas Ativas (%)")
    ax2.set_xlim(0, 105)
    ax2.set_title("Nova Base (Q1): Qualidade das Pistas (%)", fontsize=9.8)
    ax2.grid(axis="x")
    ax2.set_axisbelow(True)
    ax2.legend(fontsize=8, loc="lower right")

    fig.tight_layout(w_pad=2.2)
    fig.savefig(FIG_DIR / "fig3_phase2_global_infra.png", dpi=220)
    plt.close(fig)

    # ------------------------------------------------------------------
    # FIGURA 4: Consultas Híbridas — Estresse por Pista (Q2) + Corredores (Q3)
    # ------------------------------------------------------------------
    top_stress = p2["q2_hybrid_runway_stress"]["top15_stressed_hubs"][:10]
    s_labels = [f"{r['p1_icao']} ({r['p1_iata'] or '-'}) - {r['p1_name'][:16]}" for r in top_stress]
    s_mpr = [r["movements_per_runway"] for r in top_stress]
    s_tiers = [r["infra_stress_tier"] for r in top_stress]
    tier_colors = [RED if t == "CRITICO" else (AMBER if t == "ALTO" else BLUE_MAIN) for t in s_tiers]

    corridors = p2["q3_hybrid_intercontinental_altitude"]["top10_intercontinental_corridors"][:8]
    cor_labels = [r["corridor"] for r in corridors]
    cor_flights = [r["total_flights"] for r in corridors]
    cor_dist = [r["avg_distance_km"] for r in corridors]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.8, 4.4), dpi=220)

    ys = np.arange(len(s_labels))
    bars1 = ax1.barh(ys, s_mpr, color=tier_colors, height=0.62)
    ax1.set_yticks(ys)
    ax1.set_yticklabels(s_labels, fontsize=7.8)
    ax1.invert_yaxis()
    ax1.set_xlabel("Movimentos por Pista Ativa (Fase 1 / Fase 2)")
    ax1.set_title("Híbrida (Q2): Top 10 Hubs por Estresse de Pista", fontsize=9.8)
    ax1.grid(axis="x")
    ax1.set_axisbelow(True)
    for b, r in zip(bars1, top_stress):
        ax1.text(b.get_width() + max(s_mpr) * 0.015, b.get_y() + b.get_height() / 2,
                 f"{r['movements_per_runway']:.0f} ({r['active_runways']}p)",
                 va="center", fontsize=7.5, fontweight="bold")
    ax1.set_xlim(0, max(s_mpr) * 1.28)

    yco = np.arange(len(cor_labels))
    bars2 = ax2.barh(yco, cor_flights, color=BLUE_MAIN, height=0.62)
    ax2.set_yticks(yco)
    ax2.set_yticklabels(cor_labels, fontsize=8.5)
    ax2.invert_yaxis()
    ax2.set_xlabel("Total de Voos Intercontinentais (Jun/2015)")
    ax2.set_title("Híbrida (Q3): Top 8 Corredores Intercontinentais", fontsize=9.8)
    ax2.grid(axis="x")
    ax2.set_axisbelow(True)
    for b, d in zip(bars2, cor_dist):
        ax2.text(b.get_width() + max(cor_flights) * 0.015, b.get_y() + b.get_height() / 2,
                 f"{int(b.get_width()):,} ({d:,.0f} km)",
                 va="center", fontsize=7.5, fontweight="bold")
    ax2.set_xlim(0, max(cor_flights) * 1.44)

    fig.tight_layout(w_pad=2.2)
    fig.savefig(FIG_DIR / "fig4_hybrid_stress_corridors.png", dpi=220)
    plt.close(fig)

    print("Charts successfully generated in:", FIG_DIR)


if __name__ == "__main__":
    main()
