# Copyright (c) 2024 The Jaeger Authors.
# SPDX-License-Identifier: Apache-2.0

import argparse
import sys
from difflib import unified_diff
from bisect import insort
from prometheus_client.parser import text_string_to_metric_families
import re

# Configuration:
# Each entry in TRANSIENT_PATTERNS is keyed by a regex that matches metric names.
# For each metric-name pattern, list labels that should be normalized and the replacement.
# Use ".*" as the metric-name pattern to mean "apply to all metrics".
TRANSIENT_PATTERNS = {
    # Applies to kafka-related metrics where topic has a numeric suffix
    r'.*kafka.*': {
        'topic': {
            'pattern': r'jaeger-spans-\d+',
            'replacement': 'jaeger-spans-'
        }
    },
    # Global patterns (apply to any metric name)
    r'.*': {
        # common randomized namespace names
        'namespace': {
            'pattern': r'test-namespace-[a-z0-9]{4,}',
            'replacement': 'stable-namespace'
        },
        'pod': {
            # e.g. mysvc-123abc or coredns-5fd8b7f
            'pattern': r'[-a-z0-9]+-[a-f0-9]{4,}',
            'replacement': 'stable-pod'
        },
        'pod_name': {
            'pattern': r'[-a-z0-9]+-[a-f0-9]{4,}',
            'replacement': 'stable-pod'
        },
        # instance ids / uuids
        'instance': {
            'pattern': r'[0-9a-f]{6,}',
            'replacement': 'stable-instance'
        },
        'service_instance_id': {
            'pattern': r'.*',
            'replacement': 'stable-instance'
        },
        'uid': {
            'pattern': r'[0-9a-fA-F-]{6,}',
            'replacement': 'stable-uid'
        },
        # timestamps or numeric time labels
        'timestamp': {
            'pattern': r'.*',
            'replacement': 'stable-timestamp'
        },
        'ts': {
            'pattern': r'.*',
            'replacement': 'stable-timestamp'
        },
        # ip addresses
        'ip': {
            'pattern': r'\d+\.\d+\.\d+\.\d+',
            'replacement': '0.0.0.0'
        },
        # container IDs
        'container': {
            'pattern': r'[0-9a-f]{6,}',
            'replacement': 'stable-container'
        }
    }
}

def _match_metric_pattern(metric_name, pattern):
    """Return True if regex `pattern` matches metric_name."""
    try:
        return re.search(pattern, metric_name) is not None
    except re.error:
        return False

def suppress_transient_labels(metric_name, labels):
    """
    Normalize (replace) transient label values based on TRANSIENT_PATTERNS.

    Args:
        metric_name: The name of the metric (sample.name).
        labels: dict of label_name -> label_value

    Returns:
        New dict with certain label values replaced by stable placeholders.
    """
    labels_copy = labels.copy()

    # For each configured metric-name pattern, if it matches the metric,
    # apply its label replacements.
    for metric_pattern, label_configs in TRANSIENT_PATTERNS.items():
        if _match_metric_pattern(metric_name, metric_pattern):
            for label_name, pattern_config in label_configs.items():
                if label_name in labels_copy:
                    pattern = pattern_config.get('pattern', r'.*')
                    replacement = pattern_config.get('replacement', '')
                    # Use re.sub so partial matches get replaced as needed.
                    try:
                        labels_copy[label_name] = re.sub(pattern, replacement, labels_copy[label_name])
                    except re.error:
                        # If regex is invalid for some reason, fallback to direct replacement
                        labels_copy[label_name] = replacement

    return labels_copy


def read_metric_file(file_path):
    with open(file_path, 'r') as f:
        return f.read()


def parse_metrics(content):
    """
    Parse Prometheus text-format metrics into stable, comparable strings.

    Each metric line returned will look like:
        metric_name{label1="v1",label2="v2"} value

    If there are no labels, the braces are omitted:
        metric_name value
    """
    metrics = []
    for family in text_string_to_metric_families(content):
        for sample in family.samples:
            # sample.name is the full sample name (like my_metric or my_metric_count)
            # sample.labels is an ordered mapping (but we sort for full determinism)
            labels = dict(sample.labels)

            # Pop labels that are known to be ephemeral entirely if desired:
            labels.pop('service_instance_id', None)

            # Normalize label *values* that match transient patterns:
            labels = suppress_transient_labels(sample.name, labels)

            # Build label string in deterministic key order
            if labels:
                label_pairs = sorted(labels.items(), key=lambda x: x[0])
                label_str = ','.join(f'{k}="{v}"' for k, v in label_pairs)
                metric_line = f"{family.name}{{{label_str}}} {sample.value}"
            else:
                metric_line = f"{family.name} {sample.value}"

            # Insert in sorted order to produce deterministic diffs:
            insort(metrics, metric_line)

    return metrics


def generate_diff(file1_content, file2_content):
    if isinstance(file1_content, list):
        file1_content = ''.join(file1_content)
    if isinstance(file2_content, list):
        file2_content = ''.join(file2_content)

    metrics1 = parse_metrics(file1_content)
    metrics2 = parse_metrics(file2_content)

    diff = unified_diff(metrics1, metrics2, lineterm='', n=0)

    return '\n'.join(diff)


def write_diff_file(diff_lines, output_path):
    with open(output_path, 'w') as f:
        f.write(diff_lines)
        f.write('\n')  # Add final newline
    print(f"Diff file successfully written to: {output_path}")


def main():
    parser = argparse.ArgumentParser(description='Generate diff between two Jaeger metric files')
    parser.add_argument('--file1', help='Path to first metric file', required=True)
    parser.add_argument('--file2', help='Path to second metric file', required=True)
    parser.add_argument('--output', '-o', default='metrics_diff.txt',
                        help='Output diff file path (default: metrics_diff.txt)')

    args = parser.parse_args()

    # Read input files
    file1_text = read_metric_file(args.file1)
    file2_text = read_metric_file(args.file2)

    # Generate diff
    diff_lines = generate_diff(file1_text, file2_text)

    # Check if there are any differences
    if diff_lines:
        print("differences found between the metric files.")
        print("=== Metrics Comparison Results ===")
        print(diff_lines)
        write_diff_file(diff_lines, args.output)
        return 1

    print("no difference found")
    return 0


if __name__ == '__main__':
    sys.exit(main())
