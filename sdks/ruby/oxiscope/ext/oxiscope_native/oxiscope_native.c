#include <ruby.h>
#include <ruby/debug.h>
#include <stdint.h>

#if defined(__STDC_VERSION__) && __STDC_VERSION__ >= 201112L
static _Thread_local uint64_t oxiscope_tls_allocs = 0;
#else
static __thread uint64_t oxiscope_tls_allocs = 0;
#endif

static VALUE g_tp = Qnil;
static long g_active_sessions = 0;

static void
oxiscope_newobj_cb(VALUE tpval, void *data)
{
    (void)tpval;
    (void)data;
    oxiscope_tls_allocs++;
}

static VALUE
enable_tp_safe(VALUE tp)
{
    return rb_tracepoint_enable(tp);
}

static VALUE
disable_tp_safe(VALUE tp)
{
    return rb_tracepoint_disable(tp);
}

static VALUE
rescue_noop(VALUE arg, VALUE exc)
{
    (void)arg;
    (void)exc;
    return Qnil;
}

static VALUE
native_available_p(VALUE self)
{
    (void)self;
    return Qtrue;
}

static VALUE
native_active_p(VALUE self)
{
    (void)self;
    return g_active_sessions > 0 ? Qtrue : Qfalse;
}

static VALUE
native_start(VALUE self)
{
    (void)self;
    if (g_active_sessions == 0 && !NIL_P(g_tp)) {
        rb_rescue(enable_tp_safe, g_tp, rescue_noop, Qnil);
    }
    g_active_sessions++;
    return ULL2NUM(oxiscope_tls_allocs);
}

static VALUE
native_current(VALUE self)
{
    (void)self;
    return ULL2NUM(oxiscope_tls_allocs);
}

static VALUE
native_finish(VALUE self, VALUE start_val)
{
    (void)self;
    uint64_t end = oxiscope_tls_allocs;
    uint64_t start = NUM2ULL(start_val);
    if (g_active_sessions > 0) {
        g_active_sessions--;
        if (g_active_sessions == 0 && !NIL_P(g_tp)) {
            rb_rescue(disable_tp_safe, g_tp, rescue_noop, Qnil);
        }
    }
    return ULL2NUM(end >= start ? end - start : 0);
}

static VALUE
native_reset(VALUE self)
{
    (void)self;
    g_active_sessions = 0;
    if (!NIL_P(g_tp)) {
        rb_rescue(disable_tp_safe, g_tp, rescue_noop, Qnil);
    }
    return Qnil;
}

void
Init_oxiscope_native(void)
{
    VALUE m_oxiscope = rb_define_module("Oxiscope");
    VALUE m_native = rb_define_module_under(m_oxiscope, "NativeAllocations");

    g_tp = rb_tracepoint_new(Qnil, RUBY_INTERNAL_EVENT_NEWOBJ, oxiscope_newobj_cb, NULL);
    rb_gc_register_mark_object(g_tp);

    rb_define_singleton_method(m_native, "available?", native_available_p, 0);
    rb_define_singleton_method(m_native, "active?", native_active_p, 0);
    rb_define_singleton_method(m_native, "start!", native_start, 0);
    rb_define_singleton_method(m_native, "current", native_current, 0);
    rb_define_singleton_method(m_native, "finish!", native_finish, 1);
    rb_define_singleton_method(m_native, "reset!", native_reset, 0);
}
