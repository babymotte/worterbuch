{{- range $role, $config := $.Values.instances }}
{{- $peer := ternary "secondary" "primary" (eq $role "primary") }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: worterbuch-{{ $role }}
  labels:
    {{- include "worterbuch.labels" $ | nindent 4 }}
spec:
  # never run two pods of the same role at once, not even during a rollout
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ include "worterbuch.name" $ }}
      app.kubernetes.io/instance: worterbuch-{{ $role }}
  template:
    metadata:
      {{- with $.Values.podAnnotations }}
      annotations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      labels:
        app.kubernetes.io/name: {{ include "worterbuch.name" $ }}
        app.kubernetes.io/instance: worterbuch-{{ $role }}
        app.kubernetes.io/part-of: {{ include "worterbuch.fullname" $ }}
    spec:
      {{- with $.Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      serviceAccountName: {{ include "worterbuch.serviceAccountName" $ }}
      securityContext:
        {{- toYaml $.Values.podSecurityContext | nindent 8 }}
      volumes:
      {{- if $.Values.storage.data.enabled }}
        - name: data
          persistentVolumeClaim:
            claimName: worterbuch-{{ $role }}-data
      {{- end }}
      {{- if $.Values.storage.profiling.enabled }}
        - name: profiling
          persistentVolumeClaim:
            claimName: worterbuch-{{ $role }}-profiling
      {{- end }}
      containers:
        - name: worterbuch-{{ $role }}
          args:
            - {{ $role }}
          securityContext:
            {{- toYaml $.Values.securityContext | nindent 12 }}
          image: "{{ $.Values.image.repository }}:{{ $.Values.image.tag | default $.Chart.AppVersion }}"
          imagePullPolicy: {{ $.Values.image.pullPolicy }}
          env:
            - name: WORTERBUCH_LOG
              value: info,worterbuch_orchestrator_common::stats=warn
            - name: WORTERBUCH_TRACING
              value: info,worterbuch_redundancy_orchestrator=debug,worterbuch_orchestrator_common=debug,worterbuch_orchestrator_common::stats=warn,worterbuch=debug
            - name: WBREDUNDANCY_INSTANCE_NAME
              value: worterbuch-{{ $role }}
            - name: WBREDUNDANCY_PEER_ADDRESS
              value: worterbuch-{{ $peer }}-internal.{{ $.Release.Namespace }}.svc.cluster.local
            - name: WBREDUNDANCY_NEGOTIATION_PORT
              value: "{{ $.Values.service.port.negotiation }}"
            - name: WBREDUNDANCY_SYNC_PORT
              value: "{{ $.Values.service.port.clusterSync }}"
            - name: WBREDUNDANCY_STATS_PORT
              value: "{{ $.Values.service.port.stats }}"
            - name: WBREDUNDANCY_CONNECT_TIMEOUT
              value: "{{ $.Values.negotiation.connectTimeout }}"
            - name: WBREDUNDANCY_NEGOTIATION_TIMEOUT
              value: "{{ $.Values.negotiation.negotiationTimeout }}"
            - name: WBREDUNDANCY_SPLIT_BRAIN_CHECK_INTERVAL
              value: "{{ $.Values.negotiation.splitBrainCheckInterval }}"
            - name: WBREDUNDANCY_LEADER_YIELD_WINDOW
              value: "{{ $.Values.negotiation.leaderYieldWindow }}"
            {{- with $.Values.telemetry.endpoint.grpc }}
            - name: WBREDUNDANCY_OTLP_GRPC_ENDPOINT
              value: {{ . }}
            - name: WORTERBUCH_OPENTELEMETRY_ENDPOINT
              value: {{ . }}
            {{- end }}
            {{- with $.Values.telemetry.endpoint.http }}
            - name: WBREDUNDANCY_OTLP_HTTP_ENDPOINT
              value: {{ . }}
            {{- end }}
            - name: WORTERBUCH_PUBLIC_ADDRESS
              value: {{ (first $.Values.ingress.hosts).host }}
            - name: WORTERBUCH_TCP_BIND_ADDRESS
              value: 0.0.0.0
            - name: WORTERBUCH_WS_BIND_ADDRESS
              value: 0.0.0.0
            - name: WORTERBUCH_TCP_SERVER_PORT
              value: "{{ $.Values.service.port.tcp }}"
            - name: WORTERBUCH_WS_SERVER_PORT
              value: "{{ $.Values.service.port.http }}"
            - name: WORTERBUCH_KEEPALIVE_TIME
              value: "{{ $.Values.keepalive.time }}"
            - name: WORTERBUCH_KEEPALIVE_INTERVAL
              value: "{{ $.Values.keepalive.interval }}"
            - name: WORTERBUCH_KEEPALIVE_RETRIES
              value: "{{ $.Values.keepalive.retries }}"
            - name: WORTERBUCH_SEND_TIMEOUT
              value: "{{ $.Values.timeouts.send }}"
            - name: WORTERBUCH_SHUTDOWN_TIMEOUT
              value: "{{ $.Values.timeouts.shutdown }}"
            - name: WORTERBUCH_CHANNEL_BUFFER_SIZE
              value: "{{ $.Values.channelBufferSize }}"
            - name: WORTERBUCH_EXTENDED_MONITORING
              value: "{{ $.Values.extendedMonitoring }}"
            - name: WORTERBUCH_PERSISTENCE_INTERVAL
              value: "{{ $.Values.persistence.interval }}"
            - name: WORTERBUCH_PERSISTENCE_MODE
              value: "{{ $.Values.persistence.mode }}"
            {{- with $.Values.authToken }}
            - name: WORTERBUCH_AUTH_TOKEN
              value: "{{ . }}"
            {{- end }}
            {{- with $.Values.cors.allowedOrigins }}
            - name: WORTERBUCH_CORS_ALLOWED_ORIGINS
              value: "{{ . }}"
            {{- end }}
            - name: WORTERBUCH_SINGLE_THREADED
              value: "false"
            {{- if $.Values.profiling.enabled }}
            - name: MALLOC_CONF
              value: "{{ $.Values.profiling.mallocConf }}"
            {{- end }}
          ports:
            - name: http
              containerPort: {{ $.Values.service.port.http }}
              protocol: TCP
            - name: tcp
              containerPort: {{ $.Values.service.port.tcp }}
              protocol: TCP
            - name: cluster-sync
              containerPort: {{ $.Values.service.port.clusterSync }}
              protocol: TCP
            - name: negotiation
              containerPort: {{ $.Values.service.port.negotiation }}
              protocol: TCP
            - name: stats
              containerPort: {{ $.Values.service.port.stats }}
              protocol: TCP
          {{- with $.Values.livenessProbe }}
          livenessProbe:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          {{- with $.Values.readinessProbe }}
          readinessProbe:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          resources:
            {{- toYaml $.Values.resources | nindent 12 }}
          volumeMounts:
          {{- if $.Values.storage.data.enabled }}
            - mountPath: "/data"
              name: data
          {{- end }}
          {{- if $.Values.storage.profiling.enabled }}
            - mountPath: "/profiling"
              name: profiling
          {{- end }}
      {{- with $.Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $.Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $.Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
{{- end }}
