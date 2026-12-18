{{- define "tag-publisher-worker.validateFleetMode" -}}
{{- $mode := default "standalone" .Values.fleet.workerMode -}}
{{- $managerUrl := default "" .Values.fleet.managerUrl | trim -}}

{{- if not (has $mode (list "standalone" "managed" "shard")) -}}
{{- fail (printf "Invalid fleet.workerMode=%q. Allowed values: standalone, managed, shard." $mode) -}}
{{- end -}}

{{- if and (or (eq $mode "managed") (eq $mode "shard")) (eq $managerUrl "") -}}
{{- fail (printf "fleet.managerUrl is required when fleet.workerMode=%q." $mode) -}}
{{- end -}}
{{- end -}}