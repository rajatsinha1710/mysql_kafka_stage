#!/bin/bash

# =============================================================================
# ShipRocket Flink Pipeline - Run Script
# =============================================================================

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Utility functions
print_info() { echo -e "${BLUE}ℹ️  $1${NC}"; }
print_success() { echo -e "${GREEN}✅ $1${NC}"; }
print_warning() { echo -e "${YELLOW}⚠️  $1${NC}"; }
print_error() { echo -e "${RED}❌ $1${NC}"; }

show_usage() {
    cat << EOF
=====================================================
  ShipRocket Flink Pipeline - Run Script
=====================================================

Usage: $0 [pipeline]

Pipeline Options:
  all                      Run all pipelines (default)
  ndr                      Run NDR pipeline only
  shipments                Run Shipments pipeline only

Examples:
  $0                       # Run all pipelines
  $0 ndr                   # Run NDR pipeline only
  $0 shipments             # Run Shipments pipeline only
EOF
}

run_application() {
    local pipeline=${1:-all}
    
    if [ ! -f "target/flink-pipeline-1.0.0.jar" ]; then
        print_warning "JAR file not found. Building project first..."
        mvn clean package
    fi
    
    print_info "Running $pipeline pipeline..."
    
    case $pipeline in
        "all"|"ndr"|"shipments")
            java -jar target/flink-pipeline-1.0.0.jar "$pipeline"
            ;;
        *)
            print_error "Invalid pipeline: $pipeline"
            print_info "Valid options: all, ndr, shipments"
            exit 1
            ;;
    esac
}

# Main script logic
case "${1:-help}" in
    "all"|"ndr"|"shipments") run_application "$1" ;;
    "help"|*) show_usage ;;
esac
