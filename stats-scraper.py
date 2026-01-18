#!/usr/bin/env python3

"""
SLURM Statistics Scraper for Snakemake Workflows

This module extracts and aggregates SLURM job statistics from Snakemake workflow
execution logs, providing detailed performance metrics for each rule and sample.

Processing Steps:
    1. Scan Snakemake log directory for all .snakemake.log files
    2. Parse logs to extract job metadata (rule name, jobid, SLURM jobid, sample)
    3. Query SLURM's `seff` command for each completed job
    4. Extract performance metrics (CPU time, memory, efficiency)
    5. Generate TSV reports per rule with aggregated statistics

Output Metrics:
    - Cores per node: Number of CPU cores allocated
    - CPU Utilized: Total CPU time consumed
    - CPU Efficiency: Percentage of allocated CPU time actually used
    - Job Wall-clock time: Real elapsed time from start to finish
    - Memory Utilized: Peak memory consumption

Key Features:
    - Deduplication: Ensures each SLURM job is counted only once
    - Robust parsing: Handles log variations and multi-colon fields
    - Error handling: Gracefully manages seff failures and timeouts
    - Batch processing: Processes multiple log files for complete coverage
"""

import os
import re
import glob
import subprocess
from pathlib import Path
from collections import defaultdict

# =============================================================================
# CONFIGURATION
# =============================================================================
LOG_DIR = "/storage/scratch01/groups/bu/simSVs/tfe_unir/visor-simulations/.snakemake/log"
OUTPUT_DIR = "/storage/scratch01/groups/bu/simSVs/tfe_unir/visor-simulations/results"

RULES = ["visor_laser_tumour", "visor_laser_normal", "sniffles"]

# =============================================================================
# FUNCTIONS
# =============================================================================

def parse_seff_output(seff_output: str) -> dict | None:
    """
    Parse the output of the seff command and extract relevant metrics.
    Returns None if the job is not COMPLETED.
    """
    lines = seff_output.strip().split('\n')
    data = {}
    
    for line in lines:
        if ':' in line:
            # Handle lines with multiple ':' (e.g., "CPU Efficiency: 39.74% of 51-15:01:48")
            parts = line.split(':', 1)
            if len(parts) == 2:
                data[parts[0].strip()] = parts[1].strip()
    
    # Verify that the state is COMPLETED
    state = data.get('State', '')
    if not state.startswith('COMPLETED'):
        return None
    
    # Extract only the metrics we're interested in
    return {
        'Cores per node': data.get('Cores per node', 'N/A'),
        'CPU Utilized': data.get('CPU Utilized', 'N/A'),
        'CPU Efficiency': data.get('CPU Efficiency', 'N/A'),
        'Job Wall-clock time': data.get('Job Wall-clock time', 'N/A'),
        'Memory Utilized': data.get('Memory Utilized', 'N/A')
    }


def run_seff(slurmid: str) -> str | None:
    """
    Execute the seff command for a SLURM job ID.
    """
    try:
        result = subprocess.run(
            ['seff', slurmid],
            capture_output=True,
            text=True,
            timeout=30
        )
        if result.returncode == 0:
            return result.stdout
        else:
            print(f"    [WARN] seff failed for {slurmid}: {result.stderr.strip()}")
            return None
    except subprocess.TimeoutExpired:
        print(f"    [WARN] Timeout executing seff for {slurmid}")
        return None
    except FileNotFoundError:
        print("    [ERROR] Command 'seff' not found. Are you on a SLURM cluster?")
        return None


def extract_sid_from_benchmark(benchmark_path: str) -> str | None:
    """
    Extract the sid from the benchmark path.
    Examples:
        results/log/your_rule/sample_1.bmk -> sample_1
    """
    match = re.search(r'/([^/]+)\.bmk$', benchmark_path)
    if match:
        return match.group(1)
    return None


def parse_log_file(log_path: str, rule_name: str) -> list[dict]:
    """
    Parse a Snakemake log file and extract job information for a rule.
    
    Strategy:
    1. Find each block that starts with "rule {rule_name}:"
    2. Extract benchmark and jobid from the block
    3. Search for the submission line "Job {jobid} has been submitted with SLURM jobid {slurmid}"
    """
    results = []
    
    with open(log_path, 'r', encoding='utf-8', errors='ignore') as f:
        content = f.read()
    
    # Split content into lines for processing
    lines = content.split('\n')
    
    # Variables for tracking the current block
    in_rule_block = False
    current_benchmark = None
    current_jobid = None
    
    # We also need to map jobid -> slurmid
    jobid_to_slurmid = {}
    
    # First pass: find all submissions
    submission_pattern = re.compile(r'Job (\d+) has been submitted with SLURM jobid (\d+)')
    for line in lines:
        match = submission_pattern.search(line)
        if match:
            jobid_to_slurmid[match.group(1)] = match.group(2)
    
    # Second pass: extract info from each rule block
    i = 0
    while i < len(lines):
        line = lines[i]
        
        # Detect start of rule block
        if re.match(rf'^rule {rule_name}:\s*$', line):
            in_rule_block = True
            current_benchmark = None
            current_jobid = None
            i += 1
            continue
        
        if in_rule_block:
            # Search for benchmark
            bmk_match = re.match(r'\s*benchmark:\s*(.+\.bmk)\s*$', line)
            if bmk_match:
                current_benchmark = bmk_match.group(1).strip()
            
            # Search for jobid
            jobid_match = re.match(r'\s*jobid:\s*(\d+)\s*$', line)
            if jobid_match:
                current_jobid = jobid_match.group(1)
            
            # Detect end of block (empty line, new rule, or timestamp line)
            if (line.strip() == '' or 
                line.startswith('rule ') or 
                line.startswith('[') or
                line.startswith('Job ') or
                line.startswith('Finished ') or
                line.startswith('Error ')):
                
                # Save if we have all the info
                if current_benchmark and current_jobid:
                    sid = extract_sid_from_benchmark(current_benchmark)
                    slurmid = jobid_to_slurmid.get(current_jobid)
                    
                    if sid and slurmid:
                        results.append({
                            'sid': sid,
                            'jobid': current_jobid,
                            'slurmid': slurmid,
                            'benchmark': current_benchmark
                        })
                
                in_rule_block = False
                current_benchmark = None
                current_jobid = None
        
        i += 1
    
    # Edge case: if the file ends inside a block
    if in_rule_block and current_benchmark and current_jobid:
        sid = extract_sid_from_benchmark(current_benchmark)
        slurmid = jobid_to_slurmid.get(current_jobid)
        
        if sid and slurmid:
            results.append({
                'sid': sid,
                'jobid': current_jobid,
                'slurmid': slurmid,
                'benchmark': current_benchmark
            })
    
    return results


def process_rule(rule_name: str, log_files: list[str]) -> list[dict]:
    """
    Process all logs for a specific rule.
    """
    all_jobs = []
    seen_slurmids = set()  # To avoid duplicates
    
    for log_file in log_files:
        print(f"  Processing: {os.path.basename(log_file)}")
        jobs = parse_log_file(log_file, rule_name)
        
        for job in jobs:
            if job['slurmid'] not in seen_slurmids:
                seen_slurmids.add(job['slurmid'])
                all_jobs.append(job)
                print(f"    Found: sid={job['sid']}, jobid={job['jobid']}, slurmid={job['slurmid']}")
    
    return all_jobs


def write_tsv(rule_name: str, results: list[dict], output_dir: str):
    """
    Write the results to a TSV file.
    """
    output_file = os.path.join(output_dir, f"{rule_name}.tsv")
    
    # Create directory if it doesn't exist
    os.makedirs(output_dir, exist_ok=True)
    
    # Headers
    headers = ['sid', 'slurmid', 'Cores per node', 'CPU Utilized', 
               'CPU Efficiency', 'Job Wall-clock time', 'Memory Utilized']
    
    with open(output_file, 'w') as f:
        f.write('\t'.join(headers) + '\n')
        
        for result in results:
            row = [str(result.get(h, 'N/A')) for h in headers]
            f.write('\t'.join(row) + '\n')
    
    return output_file


def main():
    """
    Main scrapper function.
    """
    print("=" * 70)
    print("Stats Scrapper - Extracting SLURM statistics")
    print("=" * 70)
    
    # Find all log files
    log_pattern = os.path.join(LOG_DIR, "*.snakemake.log")
    log_files = sorted(glob.glob(log_pattern))
    
    if not log_files:
        print(f"\n[ERROR] No log files found in {LOG_DIR}")
        print(f"        Pattern searched: {log_pattern}")
        return
    
    print(f"\nFound {len(log_files)} log files:")
    for lf in log_files:
        print(f"  - {os.path.basename(lf)}")
    
    # Process each rule
    for rule in RULES:
        print(f"\n{'='*70}")
        print(f"RULE: {rule}")
        print(f"{'='*70}")
        
        # Extract jobs from all logs
        jobs = process_rule(rule, log_files)
        
        if not jobs:
            print(f"\n  [INFO] No jobs found for rule '{rule}'")
            continue
        
        print(f"\n  Total jobs found: {len(jobs)}")
        
        # Collect statistics with seff
        final_results = []
        
        print(f"\n  Querying seff for each job...")
        for job in jobs:
            print(f"    seff {job['slurmid']} (sid: {job['sid']})...", end=" ")
            
            seff_output = run_seff(job['slurmid'])
            
            if seff_output:
                stats = parse_seff_output(seff_output)
                
                if stats:
                    final_results.append({
                        'sid': job['sid'],
                        'slurmid': job['slurmid'],
                        **stats
                    })
                    print("✓ COMPLETED")
                else:
                    print("✗ Not completed (FAILED/CANCELLED/RUNNING)")
            else:
                print("✗ Error getting info")
        
        # Write TSV
        if final_results:
            output_file = write_tsv(rule, final_results, OUTPUT_DIR)
            print(f"\n  ✓ Saved: {output_file}")
            print(f"    Valid records: {len(final_results)} of {len(jobs)}")
        else:
            print(f"\n  [WARN] No valid results to save")
    
    print(f"\n{'='*70}")
    print("Process completed")
    print(f"{'='*70}")


if __name__ == "__main__":
    main()