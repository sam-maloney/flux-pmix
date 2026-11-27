/************************************************************\
 * Copyright 2021 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* notify.c - register and handle error notification callback
 *
 * Any notifications (from openpmix internals or from users) are
 * logged to the shell's stderr via shell_warn().  The spec has
 * much bigger plans for event notifications, but the goal here
 * is just to capture any useful errors from openpmix internals.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <jansson.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <pmix.h>
#include <pmix_server.h>

#include "codec.h"
#include "interthread.h"

#include "notify.h"
#include "alloc.h"

struct notify {
    flux_shell_t *shell;
    struct interthread *it;
    int id;
};

/* This is for the benefit of server callbacks that don't have
 * a way to be passed a user-supplied opaque pointer.
 */
static struct notify *global_notify_ctx;

static void notify_shell_cb (const flux_msg_t *msg, void *arg)
{
    int id;
    int status;
    json_t *xsource;
    json_t *xinfo;
    json_t *xresults;
    json_t *xcbfunc;
    json_t *xcbdata;
    pmix_proc_t source;
    pmix_info_t *info = NULL;
    size_t ninfo = 0;
    pmix_info_t *results = NULL;
    size_t nresults = 0;
    pmix_event_notification_cbfunc_fn_t cbfunc;
    void *cbdata;
    int i;
    int rc;
    const char *message = NULL;

    if (flux_msg_unpack (msg,
                         "{s:i s:i s:o s:o s:o s:o s:o}",
                         "id", &id,
                         "status", &status,
                         "source", &xsource,
                         "info", &xinfo,
                         "results", &xresults,
                         "cbfunc", &xcbfunc,
                         "cbdata", &xcbdata) < 0
        || codec_proc_decode (xsource, &source) < 0
        || codec_info_array_decode (xinfo, &info, &ninfo) < 0
        || codec_info_array_decode (xresults, &results, &nresults) < 0
        || codec_pointer_decode (xcbfunc, (void **)&cbfunc) < 0
        || codec_pointer_decode (xcbdata, &cbdata) < 0) {
        shell_warn ("error unpacking interthread abort_upcall message");
        goto done;
    }
    for (i = 0; i < ninfo; i++) {
        if (!strcmp (info[i].key, PMIX_EVENT_TEXT_MESSAGE)) {
            if (info[i].value.type == PMIX_STRING)
                message = info[i].value.data.string;
        }
    }
    shell_warn ("notify source=%s.%d event-status=%d%s%s",
               source.nspace,
               source.rank,
               status,
               message ? " " : "",
               message ? message : "");

    

    if(status == PMIX_EXTERNAL_ERR_BASE -1){

        char **nodes = NULL;
        char * ranks = NULL;
        int num_nodes = 0;

        for (int n = 0; n < ninfo; n++) {
            if (PMIX_CHECK_KEY(&info[n], PMIX_ALLOC_NODE_LIST)) {
                nodes = PMIx_Argv_split(info[n].value.data.string, ',');
                num_nodes = PMIx_Argv_count(nodes);
            }else if (PMIX_CHECK_KEY(&info[n], PMIX_ALLOC_CPU_LIST)) {
                ranks = strdup(info[n].value.data.string);
            }
        }

        if(NULL == nodes || NULL == ranks){
            if (cbfunc)
                cbfunc (PMIX_EVENT_ACTION_COMPLETE, NULL, 0, NULL, NULL, cbdata);
            return;            
        }
        

        json_t *R = json_object();

        json_object_set_new(R, "version", json_integer(1));

        json_t *execution = json_object();
        json_object_set_new(R, "execution", execution);

        /* R_lite */
        json_t *R_lite = json_array();
        json_object_set_new(execution, "R_lite", R_lite);

        json_t *entry = json_object();
        json_object_set_new(entry, "rank", json_string(ranks));

        json_t *children = json_object();
        json_object_set_new(children, "core", json_string("0-3"));

        json_object_set_new(entry, "children", children);
        json_array_append_new(R_lite, entry);

        /* nodelist */
        json_t *nodelist = json_array();
        for(int i = 0; i < num_nodes; i++){
            json_array_append_new(nodelist, json_string(nodes[i]));
        }
        json_object_set_new(execution, "nodelist", nodelist);
        PMIx_Argv_free(nodes);
        shell_warn ("Calling flux_pmix_release");
        char *alloc_id = strdup("test");
        if(0 != (rc = flux_pmix_release(alloc_id, R))){
            shell_warn ("flux_pmix_release returned %d", rc);
        }
    }else{
        shell_warn ("Not Calling flux_pmix_release");
    }

    if (cbfunc)
        cbfunc (PMIX_EVENT_ACTION_COMPLETE, NULL, 0, NULL, NULL, cbdata);
done:
    codec_info_array_destroy (info, ninfo);
    codec_info_array_destroy (results, nresults);
}


static void notify_server_cb (size_t evhdlr_registration_id,
                             pmix_status_t status,
                             const pmix_proc_t *source,
                             pmix_info_t info[],
                             size_t ninfo,
                             pmix_info_t results[],
                             size_t nresults,
                             pmix_event_notification_cbfunc_fn_t cbfunc,
                             void *cbdata)
{
    struct notify *notify = global_notify_ctx;

    json_t *xsource = NULL;
    json_t *xinfo = NULL;
    json_t *xresults = NULL;
    json_t *xcbfunc = NULL;
    json_t *xcbdata = NULL;

    if (!(xsource = codec_proc_encode (source))
        || !(xinfo = codec_info_array_encode (info, ninfo))
        || !(xresults = codec_info_array_encode (results, nresults))
        || !(xcbfunc = codec_pointer_encode (cbfunc))
        || !(xcbdata = codec_pointer_encode (cbdata))
        || interthread_send_pack (notify->it,
                                  "notify_upcall",
                                  "{s:i s:i s:O s:O s:O s:O s:O}",
                                  "id", evhdlr_registration_id,
                                  "status", status,
                                  "source", xsource,
                                  "info", xinfo,
                                  "results", xresults,
                                  "cbfunc", xcbfunc,
                                  "cbdata", xcbdata) < 0)
        fprintf (stderr, "error sending notify_upcall interthread message\n");
    json_decref (xsource);
    json_decref (xinfo);
    json_decref (xresults);
    json_decref (xcbfunc);
    json_decref (xcbdata);
}

void notify_destroy (struct notify *notify)
{
    if (notify) {
        int saved_errno = errno;
        if (notify->id >= 0)
            PMIx_Deregister_event_handler (notify->id, NULL, NULL);
        free (notify);
        errno = saved_errno;
        global_notify_ctx = NULL;
    }
}

struct notify *notify_create (flux_shell_t *shell, struct interthread *it)
{
    struct notify *notify;

    if (!(notify = calloc (1, sizeof (*notify))))
        return NULL;
    notify->shell = shell;
    notify->it = it;
    /* No handler is registered yet.  Before pmix v4 one never gets a
     * reference, so this is the value notify_destroy() sees there.
     */
    notify->id = -1;
#if PMIX_VERSION_MAJOR < 4
    PMIx_Register_event_handler (NULL,
                                 0,
                                 NULL,
                                 0,
                                 notify_server_cb,
                                 NULL,
                                 NULL);
#else
    if ((notify->id = PMIx_Register_event_handler (NULL,
                                                   0,
                                                   NULL,
                                                   0,
                                                   notify_server_cb,
                                                   NULL,
                                                   NULL)) < 0) {
        shell_warn ("PMIx_Register_event_handler: %s",
                    PMIx_Error_string (-1 * notify->id));
        goto error;
    }
#endif
    if (interthread_register (it, "notify_upcall", notify_shell_cb, notify) < 0)
        goto error;
    global_notify_ctx = notify;
    return notify;
error:
    notify_destroy (notify);
    return NULL;
}

// vi:ts=4 sw=4 expandtab
