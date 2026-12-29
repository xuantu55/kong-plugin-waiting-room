# in_kong <root> <docker options> <image> <command>: the command gets kong/, spec/ and the rockspec as a tar on stdin, to unpack in /w.
# Not a mount of the folder: Docker on a Mac may show the old or an empty text of a file written a moment ago, and an old test is a false green.
in_kong() {
  _root=$1; shift
  # Written in full before the container starts: in a pipe, a tar that fails halfway would still give a green run.
  _tar=$(mktemp) || return 1
  if (cd "$_root" && COPYFILE_DISABLE=1 tar --format=ustar -cf "$_tar" $(ls -d kong spec *.rockspec 2>/dev/null)); then
    _code=0; docker run --rm -i --tmpfs /w:mode=1777 "$@" < "$_tar" || _code=$?
  else _code=1; echo "the files could not be packed" >&2; fi
  rm -f "$_tar"; return $_code
}
# clean_summary <output>: true when it has exactly one summary line, with a case or a pending one, and no failure.
# It says what is good, in one form only ("1 cases", never "01 cases"); everything else is red.
clean_summary() {
  [ "$(printf '%s\n' "$1" | grep -Ec 'cases, .* failed, .* pending')" = 1 ] &&
    printf '%s\n' "$1" | grep -Eq '^([1-9][0-9]* cases, 0 failed, (0|[1-9][0-9]*)|0 cases, 0 failed, [1-9][0-9]*) pending$'
}
