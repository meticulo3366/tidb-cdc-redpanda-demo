# Line-oriented YAML rewriter used by render-pipelines.sh. POSIX awk only
# (BSD awk on macOS, gawk, mawk). See render-pipelines.sh for the rules.
#
# Variables (-v): pipeline, suffix, src, secret_vars, context_vars,
# drop_blocks, msk_root_cas, secfile. Overrides come from the environment:
# RENDER_SET_<NAME>=value.

function lead(s) { match(s, /^ */); return RLENGTH }          # leading spaces
function eff(s) { match(s, /^ *(- +)*/); return RLENGTH }     # key column, counting "- "
function blank(s) { return s ~ /^[ \t]*$/ }
function comment(s) { return s ~ /^[ \t]*#/ }
function keyof(s,   t) {                                       # mapping key on a line, or ""
  t = s
  sub(/^ *(- +)*/, "", t)
  if (match(t, /^[A-Za-z_][A-Za-z0-9_]*:/)) return substr(t, 1, RLENGTH - 1)
  return ""
}
function warn(msg) { printf("warn  %s: %s\n", pipeline, msg) > "/dev/stderr" }
function info(msg) { printf("      %s: %s\n", pipeline, msg) > "/dev/stderr" }
function spaces(n,   s) { s = ""; while (n-- > 0) s = s " "; return s }

# ${NAME}, ${NAME:default}; not Bloblang ${! ... } and not $${escaped}.
function rewrite(s,   out, tok, inner, c, name, def, hasdef, repl) {
  out = ""
  while (match(s, /\$\{[A-Za-z_][A-Za-z0-9_.]*(:[^}]*)?\}/)) {
    out = out substr(s, 1, RSTART - 1)
    tok = substr(s, RSTART, RLENGTH)
    s = substr(s, RSTART + RLENGTH)
    if (substr(out, length(out), 1) == "$") { out = out tok; continue }
    inner = substr(tok, 3, length(tok) - 3)
    c = index(inner, ":")
    if (c > 0) { name = substr(inner, 1, c - 1); def = substr(inner, c + 1); hasdef = 1 }
    else { name = inner; def = ""; hasdef = 0 }
    if (name ~ /^secrets\./) { repl = tok; used[substr(name, 9)] = 1 }
    else if (name in CONTEXT) repl = tok
    else if (name in SECRET) { repl = "${secrets." name "}"; used[name] = 1 }
    else if (("RENDER_SET_" name) in ENVIRON) { repl = ENVIRON["RENDER_SET_" name]; overridden[name] = repl }
    else if (hasdef) { repl = def; defaulted[name] = def }
    else { repl = tok; missing[name] = 1 }
    out = out repl
  }
  return out s
}

BEGIN {
  n = split(secret_vars, a, " "); for (i = 1; i <= n; i++) SECRET[a[i]] = 1
  n = split(context_vars, a, " "); for (i = 1; i <= n; i++) CONTEXT[a[i]] = 1
  n = split(drop_blocks, a, " "); for (i = 1; i <= n; i++) DROP[a[i]] = 1
  CLOUD_METRICS["prometheus"] = 1; CLOUD_METRICS["none"] = 1; CLOUD_METRICS["open_telemetry_collector"] = 1
}

{ line[NR] = $0; keep[NR] = 1 }

END {
  N = NR

  # 1. Top-level blocks Redpanda Cloud manages: http, logger; metrics unless
  #    its exporter is in the Cloud build.
  for (i = 1; i <= N; i++) {
    if (line[i] !~ /^[A-Za-z_][A-Za-z0-9_]*:/) continue
    k = keyof(line[i])
    drop = (k in DROP)
    if (k == "metrics") {
      exporter = ""
      for (j = i + 1; j <= N && line[j] !~ /^[^ \t]/; j++)
        if (!blank(line[j]) && !comment(line[j])) { exporter = keyof(line[j]); break }
      if (!(exporter in CLOUD_METRICS)) { drop = 1; warn("metrics exporter '" exporter "' is not in the Cloud build; block dropped") }
    }
    if (!drop) continue
    keep[i] = 0
    for (j = i + 1; j <= N && line[j] !~ /^[^ \t]/; j++) keep[j] = 0
    dropped = dropped " " k
    i = j - 1
  }

  # 2. MSK root CA: Amazon MSK brokers chain to public Amazon roots.
  for (i = 1; i <= N; i++) {
    if (!keep[i] || keyof(line[i]) != "root_cas" || line[i] !~ /MSK_CA_PEM/) continue
    if (msk_root_cas == "system") { keep[i] = 0; info("root_cas (MSK_CA_PEM) dropped: MSK broker certificates verify against the system trust store") }
  }

  # 3. TLS and SASL for blocks that talk to the Redpanda Cloud cluster.
  for (i = 1; i <= N; i++) {
    if (!keep[i] || keyof(line[i]) != "seed_brokers") continue
    ind = eff(line[i])
    value = line[i]; last = i
    for (j = i + 1; j <= N; j++) {
      if (blank(line[j]) || comment(line[j])) continue
      if (lead(line[j]) > ind || (lead(line[j]) == ind && line[j] ~ /^ *- /)) { value = value "\n" line[j]; last = j; continue }
      break
    }
    if (value !~ /\$\{REDPANDA_BROKERS\}/) continue

    # The mapping holding seed_brokers: siblings sit at column ind.
    start = i
    if (line[i] !~ /^ *- /) {
      for (k = i - 1; k >= 1; k--) {
        if (blank(line[k]) || comment(line[k])) continue
        if (lead(line[k]) > ind || (lead(line[k]) == ind && line[k] !~ /^ *- /)) { start = k; continue }
        if (eff(line[k]) == ind && line[k] ~ /^ *- /) start = k
        break
      }
    }
    stop = N
    for (k = last + 1; k <= N; k++) {
      if (blank(line[k]) || comment(line[k])) continue
      if (lead(line[k]) < ind) { stop = k - 1; break }
    }
    has_tls = 0; has_sasl = 0
    for (k = start; k <= stop; k++) {
      if (!keep[k] || eff(line[k]) != ind) continue
      if (keyof(line[k]) == "tls") has_tls = 1
      if (keyof(line[k]) == "sasl") has_sasl = 1
    }
    pad = spaces(ind)
    text = ""
    if (has_tls) warn("existing tls block kept at line " i "; Redpanda Cloud needs tls.enabled: true")
    else text = text "\n" pad "tls:\n" pad "  enabled: true"
    if (has_sasl) warn("existing sasl block kept at line " i "; Redpanda Cloud needs a SCRAM user")
    else {
      text = text "\n" pad "sasl:\n" pad "  - mechanism: SCRAM-SHA-256\n" \
        pad "    username: \"${secrets.RP_USER_" suffix "}\"\n" \
        pad "    password: \"${secrets.RP_PASSWORD_" suffix "}\""
      used["RP_USER_" suffix] = 1; used["RP_PASSWORD_" suffix] = 1
    }
    if (text != "") { after[last] = after[last] text; injected++ }
  }

  # 4. Variables, then checks on what Cloud cannot run.
  for (i = 1; i <= N; i++) {
    if (!keep[i]) continue
    line[i] = rewrite(line[i])
    if (comment(line[i])) continue
    if (line[i] ~ /(^|[^A-Za-z0-9_.])(env|file|file_rel|hostname)\(/)
      warn("line " i " calls an impure Bloblang function (env, file, file_rel, hostname); Redpanda Cloud allows only pure functions")
    if (keyof(line[i]) == "regexp_topics") warn("line " i ": regexp_topics is deprecated; use regexp_topics_include")
    if (keyof(line[i]) == "kafka_franz") warn("line " i ": kafka_franz is deprecated; use redpanda")
    if (keyof(line[i]) ~ /_file$/) warn("line " i ": " keyof(line[i]) " reads a local file, which a Cloud pipeline cannot do")
  }

  # Output.
  print "# Rendered for Redpanda Cloud by deploy/aws/render-pipelines.sh from"
  print "# " src ". Do not edit: change the source and re-render."
  print ""
  for (i = 1; i <= N; i++) {
    if (keep[i]) print line[i]
    if (i in after) print substr(after[i], 2)
  }

  # Report.
  if (dropped != "") info("dropped top-level:" dropped)
  if (injected) info("added tls/sasl to " injected " Redpanda Cloud block(s), user secrets RP_USER_" suffix " / RP_PASSWORD_" suffix)
  for (v in defaulted) info("inlined default " v "=" defaulted[v])
  for (v in overridden) info("override " v " from RENDER_SET_" v)
  printf("") > secfile
  for (v in used) print v > secfile
  close(secfile)
  bad = ""
  for (v in missing) bad = bad " " v
  if (bad != "") {
    printf("error %s: no default, secret or RENDER_SET_ override for:%s\n", pipeline, bad) > "/dev/stderr"
    exit 1
  }
}
