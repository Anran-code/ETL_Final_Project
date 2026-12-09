"""Export measured medians and min/max ranges; never infer or synthesize missing runs."""
import argparse
import json
from pathlib import Path


def main():
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--output', type=Path, default=Path('docs/evidence/a04-full-latency'))
    args = parser.parse_args()
    report = json.loads(args.report.read_text(encoding='utf-8'))
    if not report['passed'] or not report['queries']:
        raise ValueError('A successful comparison report is required')
    fig, axis = plt.subplots(figsize=(11, 6.4), layout='constrained')
    for layout, color, marker, offset in [('baseline', '#526b80', 'o', -.13), ('optimized', '#087f8c', 'D', .13)]:
        for i, query in enumerate(report['queries']):
            samples = query[f'{layout}_samples_ms']
            center = query[f'{layout}_median_ms']
            if len(samples) != report['repeats'] or min(samples) <= 0:
                raise ValueError('Missing or nonpositive measured samples')
            axis.errorbar(center, i + offset, xerr=[[center - min(samples)], [max(samples) - center]],
                          color=color, marker=marker, markersize=7, capsize=4, linewidth=1.6,
                          label=layout.capitalize() if i == 0 else None)
    axis.set_xscale('log')
    axis.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f'{value:g}'))
    axis.set_yticks(range(len(report['queries'])), [q['query_id'] for q in report['queries']])
    axis.invert_yaxis()
    axis.set_ylim(len(report['queries']) - .45, -.8)
    axis.set_xlabel('Execution time (ms, logarithmic scale)', labelpad=12)
    axis.set_title('openGauss: baseline and optimized queries', loc='left', fontsize=18, fontweight='bold', pad=38)
    axis.text(0, 1.035, f"{report['snapshot_id']}  |  limit {report['limit']}  |  {report['repeats']} measured runs per query",
              transform=axis.transAxes, fontsize=11, color='#526b80')
    for i, query in enumerate(report['queries']):
        axis.text(1.02, i, f"{query['speedup']:.2f}x", transform=axis.get_yaxis_transform(), va='center', color='#255c59')
    axis.text(1.02, -.65, 'Speedup', transform=axis.get_yaxis_transform(), fontsize=10, color='#526b80')
    axis.grid(axis='x', which='major', alpha=.18)
    axis.spines[['top', 'right', 'left']].set_visible(False)
    axis.tick_params(axis='y', length=0, pad=12)
    axis.legend(loc='lower right', frameon=False)
    fig.text(.01, -.015, 'Markers: median; whiskers: measured min-max. One warmup excluded. OS/database caches retained.',
             fontsize=10, color='#526b80')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for extension in ('.png', '.svg'):
        fig.savefig(args.output.with_suffix(extension), dpi=180, bbox_inches='tight', facecolor='white')
    plt.close(fig)
    print(json.dumps(dict(output=str(args.output), queries=len(report['queries']))))


if __name__ == '__main__':
    main()
