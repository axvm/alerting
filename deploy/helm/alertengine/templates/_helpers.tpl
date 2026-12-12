{{/* Labels of one component. Call with (dict "component" "api"). */}}
{{- define "alertengine.labels" -}}
app.kubernetes.io/name: alertengine
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "alertengine.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end }}

{{/* Pod annotations that change, and so restart the pods, whenever the
     configuration or the image content changes. */}}
{{- define "alertengine.podAnnotations" -}}
checksum/config: {{ include (print .Template.BasePath "/config.yaml") . | sha256sum }}
{{- if .Values.image.revision }}
alertengine/image-revision: {{ .Values.image.revision | quote }}
{{- end }}
{{- end }}

{{- define "alertengine.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
runAsNonRoot: true
capabilities: {drop: ["ALL"]}
{{- end }}

{{- define "alertengine.envFrom" -}}
- configMapRef:
    name: alertengine-config
- secretRef:
    name: {{ .Values.secretName }}
{{- end }}

{{/* What every app pod starts with: pull secrets and the migration.

     Each pod brings the schema and the topics up to its own image before
     its main container starts, so no pod ever runs against a schema older
     than its code, on install and on upgrade alike. Migrations take a lock
     in Postgres: pods starting together apply them once. While Postgres or
     Kafka is not up yet the init container fails and is started again. */}}
{{- define "alertengine.podStart" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
automountServiceAccountToken: false
initContainers:
  - name: migrate
    image: {{ include "alertengine.image" . }}
    imagePullPolicy: {{ .Values.image.pullPolicy }}
    args: ["migrate"]
    envFrom:
      {{- include "alertengine.envFrom" . | nindent 6 }}
    resources:
      requests: {cpu: 20m, memory: 32Mi}
      limits: {memory: 128Mi}
    securityContext:
      {{- include "alertengine.securityContext" . | nindent 6 }}
{{- end }}
