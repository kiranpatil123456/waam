#!/usr/bin/env bash
# Pause / resume the Fabric capacity (a paused capacity bills no compute; OneLake storage still bills).
# Usage: ./capacity_pause_resume.sh suspend|resume <capacity-name> <resource-group> [subscription-id]
# VERIFY: command/API names against current Azure docs before scheduling it.
set -euo pipefail
ACTION="${1:?suspend|resume}"; CAP="${2:?capacity name}"; RG="${3:?resource group}"; SUB="${4:-$(az account show --query id -o tsv)}"
az rest --method post \
  --url "https://management.azure.com/subscriptions/${SUB}/resourceGroups/${RG}/providers/Microsoft.Fabric/capacities/${CAP}/${ACTION}?api-version=2023-11-01"
echo "${ACTION} requested for capacity ${CAP}"
# Schedule options: Azure Automation runbook / Logic App (recurrence) / GitHub Actions cron with an Azure federated identity.
# Example crontab (UTC): resume 06:30 Mon-Fri, suspend 17:30 Mon-Fri
#   30 6  * * 1-5  ./capacity_pause_resume.sh resume  myfabriccap my-rg
#   30 17 * * 1-5  ./capacity_pause_resume.sh suspend myfabriccap my-rg
