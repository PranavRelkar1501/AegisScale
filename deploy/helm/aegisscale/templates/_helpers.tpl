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

{{/*
Init container that waits until every "host:port" in .targets accepts TCP
connections, so the app doesn't start, fail and crash-loop just because a
dependency is still starting. Reuses the component's own image (no extra
image to pull or pin). Gives up after 5 minutes so a real outage still shows.
Usage: include "aegis.waitFor" (dict "root" . "component" "daemon" "targets" (list "a:1" "b:2"))
*/}}
{{- define "aegis.waitFor" -}}
- name: wait-for-deps
  image: {{ include "aegis.image" (dict "root" .root "component" .component) }}
  imagePullPolicy: {{ .root.Values.image.pullPolicy }}
  command:
    - python
    - -c
    - |
      import socket, sys, time
      deadline = time.monotonic() + 300
      for target in sys.argv[1:]:
          host, port = target.rsplit(":", 1)
          while True:
              try:
                  socket.create_connection((host, int(port)), timeout=3).close()
                  print(f"{target} is up", flush=True)
                  break
              except OSError as exc:
                  if time.monotonic() > deadline:
                      sys.exit(f"gave up waiting for {target}: {exc}")
                  print(f"waiting for {target}: {exc}", flush=True)
                  time.sleep(3)
  args:
    {{- range .targets }}
    - {{ . | quote }}
    {{- end }}
  securityContext: {{- include "aegis.containerSecurity" .root | nindent 4 }}
  resources:
    requests: {cpu: 10m, memory: 32Mi}
    limits: {memory: 64Mi}
{{- end -}}

{{/* host:port forms of the two dependencies, for aegis.waitFor. */}}
{{- define "aegis.kafkaTarget" -}}{{ include "aegis.kafkaBootstrap" . | splitList "," | first }}{{- end -}}
{{- define "aegis.influxTarget" -}}
{{- $u := urlParse (include "aegis.influxUrl" .) -}}
{{- if contains ":" $u.host -}}{{ $u.host }}{{- else -}}{{ $u.host }}:{{ ternary "443" "80" (eq $u.scheme "https") }}{{- end -}}
{{- end -}}
