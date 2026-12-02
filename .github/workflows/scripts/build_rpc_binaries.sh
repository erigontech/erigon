#!/usr/bin/env bash
set -euo pipefail

cc=
cxx=
for suffix in '' -14 -13 -12; do
  command -v "gcc$suffix" >/dev/null && command -v "g++$suffix" >/dev/null || continue
  gcc_version=$("gcc$suffix" -dumpversion)
  gxx_version=$("g++$suffix" -dumpversion)
  if (( ${gcc_version%%.*} >= 12 && ${gxx_version%%.*} >= 12 )); then
    cc="gcc$suffix"
    cxx="g++$suffix"
    break
  fi
done

if [[ -z $cc ]]; then
  # Ubuntu 22.04 defaults to GCC 11. Extract GCC 12 for this job without changing the runner.
  gcc_dir="${BUILD_TMP:?}/gcc-12"
  mkdir -p "$gcc_dir/lists"
  cat > "$gcc_dir/apt.conf" <<'EOF'
#clear APT::Update::Pre-Invoke;
#clear APT::Update::Post-Invoke;
#clear APT::Update::Post-Invoke-Success;
EOF
  apt_options=(-c "$gcc_dir/apt.conf" -o "Dir::State::lists=$gcc_dir/lists" -o Dir::Cache::pkgcache= -o Dir::Cache::srcpkgcache=)
  (
    cd "$gcc_dir"
    apt-get "${apt_options[@]}" update -qq
    apt-get "${apt_options[@]}" download gcc-12 g++-12 cpp-12 libgcc-12-dev libstdc++-12-dev
    for package in ./*.deb; do
      dpkg-deb -x "$package" .
    done
  )
  cc="$gcc_dir/usr/bin/gcc-12"
  cxx="$gcc_dir/usr/bin/g++-12"
fi

"$cc" --version
"$cxx" --version
CC="$cc" CXX="$cxx" exec make rpcdaemon integration
