{{- define "rusty-kafka.fullname" -}}
{{- if contains .Chart.Name .Release.Name }}{{ .Release.Name | trunc 40 | trimSuffix "-" }}
{{- else }}{{ printf "%s-%s" .Release.Name .Chart.Name | trunc 40 | trimSuffix "-" }}{{ end -}}
{{- end -}}

{{- define "rusty-kafka.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "rusty-kafka.labels" -}}
{{ include "rusty-kafka.selector" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/* What follows the name of a pod in its address. */}}
{{- define "rusty-kafka.domain" -}}
{{ include "rusty-kafka.fullname" . }}-nodes.{{ .Release.Namespace }}.svc{{ with .Values.clusterDomain }}.{{ . }}{{ end }}
{{- end -}}

{{/* All nodes, as rusty-kafka --cluster wants them. */}}
{{- define "rusty-kafka.cluster" -}}
{{- $nodes := list -}}
{{- range $id := untilStep 1 (int (add1 .Values.replicas)) 1 -}}
{{- $nodes = append $nodes (printf "%d=%s-%d.%s:9093" $id (include "rusty-kafka.fullname" $) $id (include "rusty-kafka.domain" $)) -}}
{{- end -}}
{{- join "," $nodes -}}
{{- end -}}
