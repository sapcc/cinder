# Copyright (c) 2020 SAP SE
# All Rights Reserved.
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

"""
RPC server and client for communicating with other netapp drivers directly.
This allows remote calls to be made to a running netapp driver to do work on
volumes.
"""
from oslo_config import cfg
from oslo_log import log as logging
import oslo_messaging as messaging
from oslo_utils import timeutils

from cinder.i18n import _
from cinder import rpc
from cinder.volume.drivers.netapp import utils as na_utils
from cinder.volume.rpcapi import VolumeAPI
from cinder.volume import volume_utils


CONF = cfg.CONF
LOG = logging.getLogger(__name__)


class SAPNetappDriverRemoteApi(rpc.RPCAPI):
    RPC_API_VERSION = VolumeAPI.RPC_API_VERSION
    RPC_DEFAULT_VERSION = RPC_API_VERSION
    TOPIC = VolumeAPI.TOPIC
    BINARY = VolumeAPI.BINARY

    def _get_cctxt(self, version=None, host=None, **kwargs):
        kwargs['server'] = volume_utils.extract_host(host)
        return super(SAPNetappDriverRemoteApi, self)._get_cctxt(
            version=version, **kwargs)

    @volume_utils.trace
    def swap_files(self, ctxt, host, vol_name, original_file, new_file,
                   vserver=None):
        cctxt = self._get_cctxt(host=host)
        kwargs = {'vol_name': vol_name,
                  'original_file': original_file,
                  'new_file': new_file,
                  'vserver': vserver}
        try:
            return cctxt.call(
                ctxt, 'sap_swap_files_with_timestamp',
                sent_at=timeutils.utcnow().isoformat(), **kwargs)
        except messaging.RemoteError as exc:
            if exc.exc_type != 'NoSuchMethod':
                raise

        # The receiver predates sap_swap_files_with_timestamp.
        return cctxt.call(ctxt, 'swap_files', **kwargs)

    @volume_utils.trace
    def get_vserver_for_ip(self, ctxt, host, lif_ip):
        cctxt = self._get_cctxt(host=host)
        return cctxt.call(ctxt, 'get_vserver_for_ip', lif_ip=lif_ip)

    @volume_utils.trace
    def clone_file(self, ctxt, host, flex_vol, src_path,
                   dest_path, vserver, dest_exists=False, is_snapshot=False):
        cctxt = self._get_cctxt(host=host)
        return cctxt.call(ctxt, 'clone_file', flex_vol=flex_vol,
                          src_path=src_path, dest_path=dest_path,
                          vserver=vserver, dest_exists=dest_exists,
                          is_snapshot=is_snapshot)

    def file_assign_qos(self, ctxt, host, vol_name,
                        qos_policy_group_name, path, vserver=None):
        cctxt = self._get_cctxt(host=host)
        return cctxt.call(ctxt, 'file_assign_qos', vol_name=vol_name,
                          qos_policy_group_name=qos_policy_group_name,
                          path=path, vserver=vserver)


class SAPNetappDriverRemoteService(object):
    RPC_API_VERSION = SAPNetappDriverRemoteApi.RPC_API_VERSION

    target = messaging.Target(version=RPC_API_VERSION)

    def __init__(self, driver):
        self._driver = driver

    def swap_files(self, ctxt, vol_name, original_file, new_file, vserver):
        # Kept for senders that predate sap_swap_files_with_timestamp.
        return self._driver._swap_files_rpc(flexvol_name=vol_name,
                                            original_file=original_file,
                                            new_file=new_file,
                                            vserver=vserver)

    def sap_swap_files_with_timestamp(self, ctxt, vol_name, original_file,
                                      new_file, vserver, sent_at):
        # swaps 2 files using temp_file
        timestamp = sent_at
        if isinstance(timestamp, str):
            timestamp = timeutils.parse_isotime(timestamp)
        age = timeutils.delta_seconds(
            timeutils.normalize_time(timestamp),
            timeutils.utcnow())
        if age > CONF.rpc_response_timeout:
            msg = _("Rejecting expired swap_files RPC for %(orig)s "
                    "(age %(age).1fs > %(timeout)ss).") % {
                'orig': original_file,
                'age': age,
                'timeout': CONF.rpc_response_timeout}
            LOG.warning(msg)
            raise na_utils.NetAppDriverException(msg)
        return self.swap_files(ctxt, vol_name, original_file, new_file,
                               vserver)

    def get_file_sizes_by_dir(self, ctxt, path, vserver):
        # Kept for volume hosts still running pre-qtree-fix code, which looked
        # up the file sizes from migrate_unattached_qtree. Delete once no such
        # host is left in the deployment.
        return self._driver.zapi_client.get_file_sizes_by_dir_rpc(path,
                                                                  vserver)

    def get_vserver_for_ip(self, ctxt, lif_ip):
        # Returns vserver name from LIF ip
        return self._driver._get_vserver_for_ip(lif_ip)

    def clone_file(self, ctxt, flex_vol, src_path, dest_path, vserver,
                   dest_exists, is_snapshot):
        # Clones a file on ONTAP
        self._driver.zapi_client.clone_file_rpc(flex_vol=flex_vol,
                                                src_path=src_path,
                                                dest_path=dest_path,
                                                vserver=vserver,
                                                dest_exists=dest_exists,
                                                is_snapshot=is_snapshot)

    def file_assign_qos(self, ctxt, vol_name,
                        qos_policy_group_name, path, vserver):
        # Sets QOS policy on a file
        set_qos = self._driver.zapi_client.file_assign_qos_rpc
        return set_qos(flex_vol=vol_name,
                       qos_policy_group_name=qos_policy_group_name,
                       qos_policy_group_is_adaptive=True,
                       file_path=path, vserver=vserver)
