{{- define "motte-vfsd.scheduling" -}}
nodeSelector:
  {{- toYaml .Values.nodeSelector | nindent 2 }}
{{- $expressions := .Values.nodeSelectorExpressions }}
{{- /* A node without the label runs blue alone. */}}
{{- if eq (.colour | default "") "blue" }}
{{- $expressions = append $expressions (dict "key" "motte.dev/plugin" "operator" "NotIn" "values" (list "green")) }}
{{- else if .colour }}
{{- $expressions = append $expressions (dict "key" "motte.dev/plugin" "operator" "In" "values" (list "both" "green")) }}
{{- end }}
{{- with $expressions }}
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchExpressions:
            {{- toYaml . | nindent 12 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
{{- define "motte-vfsd.image" -}}
{{- $image := required "image.repository is required" .Values.image.repository -}}
{{- if .Values.image.digest -}}
{{- if not (hasPrefix "sha256:" .Values.image.digest) }}{{ fail "image.digest must be a sha256 digest" }}{{ end -}}
{{- printf "%s@%s" $image .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" $image (required "image.digest or image.tag is required" .Values.image.tag) -}}
{{- end -}}
{{- end -}}
