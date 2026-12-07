# frozen_string_literal: true

def write_noop_makefile
  File.write("Makefile", <<~MAKE)
    all:
    \t@true
    install:
    \t@true
    clean:
    \t@true
    distclean:
    \t@rm -f Makefile mkmf.log
  MAKE
end

if RUBY_ENGINE != "ruby"
  write_noop_makefile
  exit 0
end

require "mkmf"

if have_header("ruby/debug.h") && have_func("rb_tracepoint_new", "ruby/debug.h")
  $CFLAGS << " -O2"
  create_makefile("oxiscope/oxiscope_native")
else
  write_noop_makefile
end
