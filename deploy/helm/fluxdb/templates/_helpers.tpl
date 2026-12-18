{{- define "fluxdb.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "fluxdb.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "fluxdb.selectorLabels" -}}
app.kubernetes.io/name: {{ include "fluxdb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "fluxdb.labels" -}}
{{ include "fluxdb.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "fluxdb.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{/* guards */}}
{{- define "fluxdb.validate" -}}
{{- if and (gt (int .Values.replicaCount) 1) (not .Values.replication.enabled) -}}
{{- fail "replicaCount > 1 requires replication.enabled=true: separate unreplicated nodes would silently diverge." -}}
{{- end -}}
{{- if and .Values.replication.enabled (or (lt (int .Values.replication.leaderOrdinal) 0) (ge (int .Values.replication.leaderOrdinal) (int .Values.replicaCount))) -}}
{{- fail "replication.leaderOrdinal must be between 0 and replicaCount-1." -}}
{{- end -}}
{{- if not (has .Values.server.fsync (list "always" "everysec" "no")) -}}
{{- fail "server.fsync must be one of: always, everysec, no." -}}
{{- end -}}
{{- end -}}
