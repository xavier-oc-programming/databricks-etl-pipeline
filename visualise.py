import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import seaborn as sns

PLOTS_DIR = Path('plots')
PLOTS_DIR.mkdir(exist_ok=True)

sns.set_theme(style='whitegrid', font_scale=1.1)
ACCENT = '#EA580C'
BLUE = '#1D4ED8'


def plot_hourly_demand(data: list[dict]) -> str:
    """Bar chart — taxi trips by hour of day."""
    hours = [row['hour_of_day'] for row in data]
    counts = [row['count'] for row in data]

    fig, ax = plt.subplots(figsize=(12, 5))
    bars = ax.bar(hours, counts, color=ACCENT, alpha=0.85, width=0.7)
    ax.set_xlabel('Hour of Day')
    ax.set_ylabel('Number of Trips')
    ax.set_title('NYC Taxi Demand by Hour — January 2023', fontweight='bold', pad=14)
    ax.set_xticks(range(24))
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f'{int(x):,}'))
    peak_hour = hours[counts.index(max(counts))]
    bars[peak_hour].set_color(BLUE)
    ax.annotate(f'Peak: {peak_hour}:00', xy=(peak_hour, max(counts)),
                xytext=(peak_hour + 1.5, max(counts) * 0.97),
                fontsize=9, color=BLUE)
    fig.tight_layout()
    path = str(PLOTS_DIR / 'hourly_demand.png')
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_payment_breakdown(data: list[dict]) -> str:
    """Pie chart + bar chart — payment type distribution and avg fare."""
    labels = [row['payment_type_label'] or 'Unknown' for row in data]
    trips = [row['trips'] for row in data]
    avg_fares = [round(row['avg_fare'], 2) for row in data]
    total = sum(trips)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))

    colors = [ACCENT, BLUE, '#6B7280', '#D97706', '#059669']

    # Only show percentage label on slices > 2% to avoid overlap
    def autopct_fn(pct):
        return f'{pct:.1f}%' if pct > 2 else ''

    wedges, texts, autotexts = ax1.pie(
        trips,
        labels=None,
        autopct=autopct_fn,
        colors=colors[:len(labels)],
        startangle=90,
        pctdistance=0.75,
        wedgeprops={'linewidth': 1, 'edgecolor': 'white'}
    )
    for at in autotexts:
        at.set_fontsize(10)
        at.set_fontweight('bold')
        at.set_color('white')

    ax1.legend(
        wedges, [f'{l} ({t/total*100:.1f}%)' for l, t in zip(labels, trips)],
        loc='lower center', bbox_to_anchor=(0.5, -0.12),
        fontsize=9, frameon=False, ncol=2
    )
    ax1.set_title('Payment Type Distribution', fontweight='bold', pad=12)

    bars = ax2.bar(labels, avg_fares, color=colors[:len(labels)], alpha=0.88, width=0.55)
    ax2.set_xlabel('Payment Type')
    ax2.set_ylabel('Average Fare (USD)')
    ax2.set_title('Average Fare by Payment Type', fontweight='bold')
    ax2.set_ylim(0, max(avg_fares) * 1.18)
    ax2.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f'${x:.0f}'))
    ax2.tick_params(axis='x', labelsize=9)
    for bar, v in zip(bars, avg_fares):
        ax2.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.25,
                 f'${v:.2f}', ha='center', fontsize=9, fontweight='bold')

    fig.tight_layout()
    path = str(PLOTS_DIR / 'payment_breakdown.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    return path


def plot_daily_summary(data: list[dict]) -> str:
    """Bar chart — trips and avg fare by day of week."""
    day_names = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat']
    days = [day_names[row['day_of_week'] - 1] for row in data]
    trips = [row['trips'] for row in data]
    avg_fares = [round(row['avg_fare'], 2) for row in data]
    is_weekend = [row['is_weekend'] for row in data]

    colors = [ACCENT if w else BLUE for w in is_weekend]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))

    ax1.bar(days, trips, color=colors, alpha=0.85)
    ax1.set_xlabel('Day of Week')
    ax1.set_ylabel('Number of Trips')
    ax1.set_title('Trips by Day of Week', fontweight='bold')
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f'{int(x):,}'))

    ax2.bar(days, avg_fares, color=colors, alpha=0.85)
    ax2.set_xlabel('Day of Week')
    ax2.set_ylabel('Average Fare (USD)')
    ax2.set_title('Average Fare by Day of Week', fontweight='bold')
    ax2.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f'${x:.2f}'))

    from matplotlib.patches import Patch
    legend_elements = [
        Patch(facecolor=ACCENT, label='Weekend'),
        Patch(facecolor=BLUE, label='Weekday'),
    ]
    ax1.legend(handles=legend_elements, loc='upper right')

    fig.tight_layout()
    path = str(PLOTS_DIR / 'daily_summary.png')
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_speed_by_hour(data: list[dict]) -> str:
    """Line chart — average speed by hour (shows rush hour slowdowns)."""
    hours = [row['hour_of_day'] for row in data]
    avg_speeds = [round(row['avg_speed'], 2) for row in data]
    median_speeds = [round(row['median_speed'], 2) for row in data]

    fig, ax = plt.subplots(figsize=(12, 5))
    ax.plot(hours, avg_speeds, color=ACCENT, linewidth=2.5, marker='o',
            markersize=5, label='Average speed')
    ax.plot(hours, median_speeds, color=BLUE, linewidth=2, linestyle='--',
            marker='s', markersize=4, label='Median speed')
    ax.set_xlabel('Hour of Day')
    ax.set_ylabel('Speed (mph)')
    ax.set_title('Taxi Speed by Hour — Rush Hour Slowdowns Visible', fontweight='bold', pad=14)
    ax.set_xticks(range(24))
    ax.legend()
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f'{x:.0f} mph'))

    ax.axvspan(7, 9, alpha=0.08, color='red')
    ax.axvspan(16, 19, alpha=0.08, color='red')

    # Label the shaded zones directly on the chart
    ax.text(8, ax.get_ylim()[1] * 0.97, 'AM Rush\n7–9am', ha='center', va='top',
            fontsize=8, color='#dc2626', fontstyle='italic')
    ax.text(17.5, ax.get_ylim()[1] * 0.97, 'PM Rush\n4–7pm', ha='center', va='top',
            fontsize=8, color='#dc2626', fontstyle='italic')

    fig.tight_layout()
    path = str(PLOTS_DIR / 'speed_by_hour.png')
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def plot_airport_trips(data: list[dict]) -> str:
    """Bar chart — JFK vs Newark airport trip comparison."""
    labels = [row['rate_code_label'] for row in data]
    trips = [row['trips'] for row in data]
    avg_fares = [round(row['avg_fare'], 2) for row in data]
    avg_distances = [round(row['avg_distance'], 2) for row in data]

    fig, axes = plt.subplots(1, 3, figsize=(14, 5))
    colors = [ACCENT, BLUE]

    for ax, values, title, fmt in [
        (axes[0], trips, 'Trip Count', lambda v: f'{int(v):,}'),
        (axes[1], avg_fares, 'Avg Fare (USD)', lambda v: f'${v:.2f}'),
        (axes[2], avg_distances, 'Avg Distance (miles)', lambda v: f'{v:.1f} mi'),
    ]:
        bars = ax.bar(labels, values, color=colors[:len(labels)], alpha=0.85)
        ax.set_title(title, fontweight='bold')
        for bar, val in zip(bars, values):
            ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + max(values) * 0.01,
                    fmt(val), ha='center', fontsize=9)

    fig.suptitle('JFK vs Newark Airport Trips — January 2023', fontweight='bold', y=1.02)
    fig.tight_layout()
    path = str(PLOTS_DIR / 'airport_trips.png')
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)
    return path


def generate_all_plots(outputs_dir: str = 'outputs') -> list[str]:
    """Load all JSON results and generate all charts. Return list of paths."""
    outputs_path = Path(outputs_dir)
    generated = []

    plot_map = {
        'hourly_demand': plot_hourly_demand,
        'payment_breakdown': plot_payment_breakdown,
        'daily_summary': plot_daily_summary,
        'speed_by_hour': plot_speed_by_hour,
        'airport_trips': plot_airport_trips,
    }

    for key, plot_fn in plot_map.items():
        json_path = outputs_path / f'{key}.json'
        if json_path.exists():
            with open(json_path) as f:
                data = json.load(f)
            path = plot_fn(data)
            generated.append(path)
            print(f"Generated: {path}")
        else:
            print(f"Skipped {key} — {json_path} not found")

    return generated


if __name__ == '__main__':
    paths = generate_all_plots()
    print(f"\n{len(paths)} plot(s) generated in {PLOTS_DIR}/")
