{{- range $role, $config := $.Values.instances }}
---
# used by the other instance for role negotiation and state sync; must also route to pods that are not ready
apiVersion: v1
kind: Service
metadata:
  name: worterbuch-{{ $role }}-internal
  labels:
    {{- include "worterbuch.labels" $ | nindent 4 }}
spec:
  type: ClusterIP
  ports:
    - port: {{ $.Values.service.port.clusterSync }}
      targetPort: cluster-sync
      protocol: TCP
      name: cluster-sync
    - port: {{ $.Values.service.port.negotiation }}
      targetPort: negotiation
      protocol: TCP
      name: negotiation
  selector:
    app.kubernetes.io/name: {{ include "worterbuch.name" $ }}
    app.kubernetes.io/instance: worterbuch-{{ $role }}
  publishNotReadyAddresses: true
---
apiVersion: v1
kind: Service
metadata:
  name: worterbuch-{{ $role }}-stats
  labels:
    {{- include "worterbuch.labels" $ | nindent 4 }}
spec:
  type: {{ $.Values.service.type }}
  ports:
    - port: {{ $.Values.service.port.stats }}
      targetPort: stats
      protocol: TCP
      name: stats
      {{- if and (eq $.Values.service.type "NodePort") $config.statsNodePort }}
      nodePort: {{ $config.statsNodePort }}
      {{- end }}
  selector:
    app.kubernetes.io/name: {{ include "worterbuch.name" $ }}
    app.kubernetes.io/instance: worterbuch-{{ $role }}
  publishNotReadyAddresses: true
{{- end }}
---
# client access; the readiness probe makes sure only the leader receives traffic
apiVersion: v1
kind: Service
metadata:
  name: worterbuch-leader
  labels:
    {{- include "worterbuch.labels" $ | nindent 4 }}
spec:
  type: {{ $.Values.service.type }}
  ports:
    - port: {{ $.Values.service.port.http }}
      targetPort: http
      protocol: TCP
      name: http
      {{- if and (eq $.Values.service.type "NodePort") $.Values.service.httpNodePort }}
      nodePort: {{ $.Values.service.httpNodePort }}
      {{- end }}
    - port: {{ $.Values.service.port.tcp }}
      targetPort: tcp
      protocol: TCP
      name: tcp
      {{- if and (eq $.Values.service.type "NodePort") $.Values.service.tcpNodePort }}
      nodePort: {{ $.Values.service.tcpNodePort }}
      {{- end }}
  selector:
    app.kubernetes.io/name: {{ include "worterbuch.name" $ }}
    app.kubernetes.io/part-of: {{ include "worterbuch.fullname" $ }}
  publishNotReadyAddresses: false
