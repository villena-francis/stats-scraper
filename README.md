# SLURM Stats Scraper

## Overview

This Python script parses Snakemake execution logs to identify SLURM jobs, queries their performance metrics using `seff`, and generates TSV reports with resource usage statistics per rule.

**Use case:** Analyze computational resource usage of your Snakemake workflows running on Linux HPC clusters with SLURM to optimize resource allocation and identify bottlenecks.


## Features

- **Automatic log parsing**: Extracts job metadata from Snakemake logs
- **Performance metrics**: CPU time, memory usage, and efficiency statistics
- **Smart deduplication**: Prevents counting the same job multiple times
- **Robust error handling**: Gracefully handles failed jobs and seff timeouts
- **Batch processing**: Processes multiple log files in one run

## 🚧 **Under Construction** 🚧
Stay tuned for updates!