{{/*
Expand the name of the chart.
*/}}
{{- define "gpu-observability.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "gpu-observability.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "gpu-observability.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "gpu-observability.labels" -}}
helm.sh/chart: {{ include "gpu-observability.chart" . }}
{{ include "gpu-observability.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "gpu-observability.selectorLabels" -}}
app.kubernetes.io/name: {{ include "gpu-observability.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Namespace name
*/}}
{{- define "gpu-observability.namespace" -}}
{{- .Values.namespace.name | default "observability" }}
{{- end }}

{{/*
Agent labels
*/}}
{{- define "gpu-observability.agent.labels" -}}
{{ include "gpu-observability.labels" . }}
app.kubernetes.io/component: agent
{{- end }}

{{- define "gpu-observability.agent.selectorLabels" -}}
app: gpu-agent
{{- end }}

{{/*
Alloy labels
*/}}
{{- define "gpu-observability.alloy.labels" -}}
{{ include "gpu-observability.labels" . }}
app.kubernetes.io/component: alloy
{{- end }}

{{- define "gpu-observability.alloy.selectorLabels" -}}
app: alloy
{{- end }}

{{/*
Mimir labels
*/}}
{{- define "gpu-observability.mimir.labels" -}}
{{ include "gpu-observability.labels" . }}
app.kubernetes.io/component: mimir
{{- end }}

{{- define "gpu-observability.mimir.selectorLabels" -}}
app: mimir
{{- end }}

{{/*
MinIO labels
*/}}
{{- define "gpu-observability.minio.labels" -}}
{{ include "gpu-observability.labels" . }}
app.kubernetes.io/component: minio
{{- end }}

{{- define "gpu-observability.minio.selectorLabels" -}}
app: minio
{{- end }}

{{/*
Grafana labels
*/}}
{{- define "gpu-observability.grafana.labels" -}}
{{ include "gpu-observability.labels" . }}
app.kubernetes.io/component: grafana
{{- end }}

{{- define "gpu-observability.grafana.selectorLabels" -}}
app: grafana
{{- end }}
