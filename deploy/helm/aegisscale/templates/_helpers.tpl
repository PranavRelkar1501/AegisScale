{{/* Resource names: <release>-aegisscale-<component>, capped at 63 chars (DNS label limit). */}}
{{- define "aegis.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "aegis.name" -}}
{{- printf "%s-%s" (include "aegis.fullname" .root) .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Recommended labels: tools (kubectl, Grafana, Argo CD) group resources by them. */}}
{{- define "aegis.labels" -}}
app.kubernetes.io/name: {{ .component }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/part-of: aegisscale
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version }}
{{- end -}}

{{/* Selector labels: must never change after install (selectors are immutable). */}}
{{- define "aegis.selector" -}}
app.kubernetes.io/name: {{ .component }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
{{- end -}}

{{- define "aegis.image" -}}
{{- $repo := printf "aegisscale-%s" .component -}}
{{- if .root.Values.image.registry -}}
{{- printf "%s/%s:%s" .root.Values.image.registry $repo .root.Values.image.tag -}}
{{- else -}}
{{- printf "%s:%s" $repo .root.Values.image.tag -}}
{{- end -}}
{{- end -}}

{{- define "aegis.secretName" -}}
{{- .Values.secrets.existingSecret | default (printf "%s-secrets" (include "aegis.fullname" .)) -}}
{{- end -}}

{{- define "aegis.kafkaBootstrap" -}}
{{- if .Values.redpanda.enabled -}}
{{- printf "%s:29092" (include "aegis.name" (dict "root" . "component" "redpanda")) -}}
{{- else -}}
{{- required "redpanda.externalBootstrap is required when redpanda.enabled=false" .Values.redpanda.externalBootstrap -}}
{{- end -}}
{{- end -}}

{{- define "aegis.influxUrl" -}}
{{- if .Values.influxdb.enabled -}}
{{- printf "http://%s:8086" (include "aegis.name" (dict "root" . "component" "influxdb")) -}}
{{- else -}}
{{- required "influxdb.externalUrl is required when influxdb.enabled=false" .Values.influxdb.externalUrl -}}
{{- end -}}
{{- end -}}

{{/* Hardened pod and container security, the Kubernetes version of Compose's x-hardened. */}}
{{- define "aegis.podSecurity" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
fsGroup: 10001
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "aegis.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{/* Environment shared by the InfluxDB clients (daemon, api). */}}
{{- define "aegis.influxEnv" -}}
- name: INFLUX_URL
  value: {{ include "aegis.influxUrl" . | quote }}
- name: INFLUX_ORG
  value: {{ .Values.influx.org | quote }}
- name: RAW_BUCKET
  value: {{ .Values.influx.rawBucket | quote }}
- name: EVENTS_BUCKET
  value: {{ .Values.influx.eventsBucket | quote }}
- name: INFLUX_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "aegis.secretName" . }}
      key: influx-token
{{- end -}}
