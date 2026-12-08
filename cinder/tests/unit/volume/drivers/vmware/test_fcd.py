# Copyright (c) 2017 VMware, Inc.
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

"""Test suite for VMware vCenter FCD driver."""

from unittest import mock

import ddt
import oslo_messaging as messaging
from oslo_utils import timeutils
from oslo_utils import units
from oslo_vmware import exceptions as vexc
from oslo_vmware import image_transfer
from oslo_vmware.objects import datastore
from oslo_vmware import vim_util

from cinder import context
from cinder import exception as cinder_exceptions
from cinder.objects import snapshot as snapshot_obj
from cinder.tests.unit import fake_constants as fake
from cinder.tests.unit import fake_snapshot
from cinder.tests.unit import fake_volume
from cinder.tests.unit import test
from cinder.tests.unit import utils as test_utils
from cinder.volume import configuration
from cinder.volume.drivers.vmware import fcd
from cinder.volume.drivers.vmware import vmdk
from cinder.volume.drivers.vmware import volumeops
from cinder.volume import volume_utils


@ddt.ddt
class VMwareVStorageObjectDriverTestCase(test.TestCase):

    IP = 'localhost'
    PORT = 2321
    IMG_TX_TIMEOUT = 10
    MAX_OBJECTS = 100
    RESERVED_PERCENTAGE = 0
    VMDK_DRIVER = vmdk.VMwareVcVmdkDriver
    FCD_DRIVER = fcd.VMwareVStorageObjectDriver
    VC_VERSION = "6.7.0"

    VOL_ID = 'abcdefab-cdef-abcd-efab-cdefabcdefab'
    SRC_VOL_ID = '9b3f6f1b-03a9-4f1e-aaff-ae15122b6ccf'
    DISPLAY_NAME = 'foo'
    VOL_TYPE_ID = 'd61b8cb3-aa1b-4c9b-b79e-abcdbda8b58a'
    VOL_SIZE = 2
    PROJECT_ID = 'd45beabe-f5de-47b7-b462-0d9ea02889bc'
    IMAGE_ID = 'eb87f4b0-d625-47f8-bb45-71c43b486d3a'
    IMAGE_NAME = 'image-1'

    def setUp(self):
        super(VMwareVStorageObjectDriverTestCase, self).setUp()

        self._config = mock.Mock(spec=configuration.Configuration)
        self._config.vmware_host_ip = self.IP
        self._config.vmware_host_port = self.PORT
        self._config.vmware_image_transfer_timeout_secs = self.IMG_TX_TIMEOUT
        self._config.vmware_max_objects_retrieval = self.MAX_OBJECTS
        self._config.vmware_storage_profile = None
        self._config.reserved_percentage = self.RESERVED_PERCENTAGE
        self._config.vmware_datastores_as_pools = False
        self._config.kmip_api_url = mock.sentinel.kmip_api_url
        self._config.barbican_url = mock.sentinel.barbican_url
        self._config.vmware_snapshot_format = "COW"
        self._config.sap_netapp_credentials = {}
        self._config.enable_image_cache = False
        self._driver = fcd.VMwareVStorageObjectDriver(
            configuration=self._config)
        scheduler_rpcapi = mock.MagicMock()
        scheduler_rpcapi.get_pools.return_value = []
        self._driver._scheduler_rpcapi = scheduler_rpcapi
        self._driver._vc_version = self.VC_VERSION
        self._driver._storage_policy_enabled = True
        self._context = context.get_admin_context()
        self.updated_at = timeutils.utcnow()

    @mock.patch.object(VMDK_DRIVER, 'do_setup')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_do_setup(self, vops, vmdk_do_setup):
        self._driver._storage_policy_enabled = False
        self._driver.do_setup(self._context)

        vmdk_do_setup.assert_called_once_with(self._context)
        vops.set_vmx_version.assert_called_once_with('vmx-13')
        self.assertFalse(self._driver._use_fcd_snapshot)
        self.assertTrue(self._driver._storage_policy_enabled)

    @mock.patch.object(VMDK_DRIVER, 'session')
    def test_get_volume_stats(self, session):
        retr_result_mock = mock.Mock(spec=['objects'])
        retr_result_mock.objects = []
        session.vim.RetrievePropertiesEx.return_value = retr_result_mock
        session.vim.service_content.about.instanceUuid = 'fake-service'
        stats = self._driver.get_volume_stats()

        self.assertEqual('VMware', stats['vendor_name'])
        self.assertEqual(self._driver.VERSION, stats['driver_version'])
        self.assertEqual(self._driver.STORAGE_TYPE, stats['storage_protocol'])
        self.assertEqual(0, stats['reserved_percentage'])
        self.assertEqual(0, stats['total_capacity_gb'])
        self.assertEqual(0, stats['free_capacity_gb'])
        self.assertEqual(fcd.LOCATION_DRIVER_NAME + ":fake-service",
                         stats['location_info'])

    def _create_volume_dict(self,
                            vol_id=VOL_ID,
                            display_name=DISPLAY_NAME,
                            volume_type_id=VOL_TYPE_ID,
                            status='available',
                            size=VOL_SIZE,
                            attachment=None,
                            project_id=PROJECT_ID):
        return {'id': vol_id,
                'display_name': display_name,
                'name': 'volume-%s' % vol_id,
                'volume_type_id': volume_type_id,
                'status': status,
                'size': size,
                'volume_attachment': attachment,
                'project_id': project_id,
                }

    def _create_volume_obj(self,
                           vol_id=VOL_ID,
                           display_name=DISPLAY_NAME,
                           volume_type_id=VOL_TYPE_ID,
                           status='available',
                           size=VOL_SIZE,
                           attachment=None,
                           project_id=PROJECT_ID):
        vol = self._create_volume_dict(
            vol_id, display_name, volume_type_id, status, size, attachment,
            project_id)
        return fake_volume.fake_volume_obj(self._context, **vol)

    @mock.patch.object(FCD_DRIVER, '_get_storage_profile')
    @mock.patch.object(VMDK_DRIVER, '_select_ds_for_volume')
    def test_select_ds_fcd(self, select_datastore, get_storage_profile):
        profile = mock.sentinel.profile
        get_storage_profile.return_value = profile

        datastore = mock.sentinel.datastore
        summary = mock.Mock(datastore=datastore)
        volume = self._create_volume_obj()
        folder = volume.name + '/'
        select_datastore.return_value = (mock.ANY, mock.ANY, folder, summary)

        ret = self._driver._select_ds_fcd(volume)
        self.assertEqual(datastore, ret)
        select_datastore.assert_called_once_with(volume, cinder_host=None)

        cinder_host = 'other-host@vmware_fcd#other_ds'
        ret = self._driver._select_ds_fcd(volume, cinder_host=cinder_host)
        self.assertEqual(datastore, ret)
        select_datastore.assert_called_with(volume, cinder_host=cinder_host)

    @mock.patch.object(VMDK_DRIVER, '_get_dc')
    @mock.patch.object(VMDK_DRIVER, '_select_ds_for_volume')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def _test_get_temp_image_folder(
            self, vops, select_datastore, get_dc, preallocated=False):
        host = mock.sentinel.host
        summary = mock.Mock()
        summary.name = 'ds-1'
        volume = self._create_volume_obj()
        rp = mock.sentinel.rp
        folder = volume.name + '/'
        select_datastore.return_value = (host, rp, folder, summary)

        dc_ref = mock.sentinel.dc_ref
        vops.get_dc.return_value = dc_ref
        get_dc.return_value = dc_ref
        ret = self._driver._get_temp_image_folder_from_volume(volume)
        self.assertEqual(
            (dc_ref, summary, volume.name + '/'), ret)
        select_datastore.assert_called_once()
        vops.get_dc.assert_called_once_with(host)
        vops.create_datastore_folder.assert_called_once_with(
            summary.name, volume.name + '/', dc_ref)

    def test_get_temp_image_folder(self):
        self._test_get_temp_image_folder()

    def test_get_temp_image_folder_preallocated(self):
        self._test_get_temp_image_folder(preallocated=True)

    @mock.patch.object(VMDK_DRIVER, '_get_disk_type')
    @ddt.data(('eagerZeroedThick', 'eagerZeroedThick'),
              ('thick', 'preallocated'),
              ('thin', 'thin'))
    @ddt.unpack
    def test_get_disk_type(
            self, extra_spec_disk_type, exp_ret_val, vmdk_get_disk_type):
        vmdk_get_disk_type.return_value = extra_spec_disk_type

        volume = mock.sentinel.volume
        ret = self._driver._get_disk_type(volume)
        self.assertEqual(exp_ret_val, ret)

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, '_get_disk_type')
    @mock.patch.object(FCD_DRIVER, '_get_storage_profile_id')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @ddt.data({}, [{'key': 'signature_verified', 'value': 1}])
    def test_create_volume(self, glance_metadata, vops, get_storage_profile_id,
                           get_disk_type, select_ds_fcd,
                           provider_loc_to_ds_name_loc):
        ds_ref = mock.sentinel.ds_ref
        select_ds_fcd.return_value = ds_ref

        disk_type = mock.sentinel.disk_type
        get_disk_type.return_value = disk_type

        profile_id = mock.sentinel.profile_id
        get_storage_profile_id.return_value = profile_id

        fcd_loc = mock.Mock()
        provider_loc = mock.sentinel.provider_loc
        fcd_loc.provider_location.return_value = provider_loc
        vops.create_fcd.return_value = fcd_loc
        provider_loc_to_ds_name_loc.return_value = provider_loc
        extra_specs = {'image_service:store_id': 'fake-store'}
        test_utils.create_volume_type(
            self._context.elevated(), id=fake.VOLUME_TYPE_ID,
            name="test_type", extra_specs=extra_specs)
        volume = self._create_volume_obj(volume_type_id=fake.VOLUME_TYPE_ID)
        volume.volume_glance_metadata = glance_metadata
        ret = self._driver.create_volume(volume)

        if not glance_metadata:
            self.assertEqual({'provider_location': provider_loc}, ret)
            select_ds_fcd.assert_called_once_with(volume)
            get_disk_type.assert_called_once_with(volume)
            vops.create_fcd.assert_called_once_with(
                volume.id, volume.name, volume.size * units.Ki,
                ds_ref, disk_type,
                profile_id=profile_id,
                key_id=None)
        else:
            self.assertIsNone(ret)
            select_ds_fcd.assert_not_called()
            get_disk_type.assert_not_called()
            vops.create_fcd.assert_not_called()

    @mock.patch.object(volumeops.VMwareVolumeOps,
                       'file_list_in_folder')
    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_delete_fcd(self, vops, from_provider_loc, file_list):
        fcd_loc = mock.sentinel.fcd_loc
        from_provider_loc.return_value = fcd_loc
        file_list.return_value = []
        provider_loc = mock.sentinel.provider_loc
        self._driver._delete_fcd(provider_loc)
        from_provider_loc.test_assert_called_once_with(provider_loc)
        vops.delete_fcd.assert_called_once_with(fcd_loc, delete_folder=True)

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_delete_fcd')
    def test_delete_volume(self, delete_fcd, provider_loc_to_moref_loc):
        volume = self._create_volume_obj()
        volume.provider_location = 'foo@ds1'
        provider_loc_to_moref_loc.return_value = volume.provider_location
        self._driver.delete_volume(volume)
        delete_fcd.assert_called_once_with(volume.provider_location)

    @mock.patch.object(FCD_DRIVER, '_delete_fcd')
    def test_delete_volume_empty_provider_location(self, delete_fcd):
        volume = self._create_volume_obj()
        self._driver.delete_volume(volume)
        delete_fcd.assert_not_called()

    @mock.patch.object(VMDK_DRIVER, '_get_connection_capabilities')
    @mock.patch.object(volume_utils, 'extract_host')
    @mock.patch.object(FCD_DRIVER, '_get_connector_config')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, '_get_storage_profile_id')
    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, '_get_adapter_type')
    def test_initialize_connection(
            self, get_adapter_type, from_provider_location,
            get_storage_profile_id, vops,
            provider_loc_to_moref_loc, get_connector_config,
            extract_host, vcenter_instance_uuid):
        fcd_loc = mock.Mock(
            fcd_id=mock.sentinel.fcd_id, ds_ref_val=mock.sentinel.ds_ref_val)
        from_provider_location.return_value = fcd_loc
        provider_loc_to_moref_loc.return_value = fcd_loc

        adapter_type = mock.sentinel.adapter_type
        get_adapter_type.return_value = adapter_type
        backing = mock.MagicMock()
        vops.get_backing.return_value = backing
        get_connector_config.return_value = mock.sentinel.config
        extract_host.return_value = mock.sentinel.host
        volume = self._create_volume_obj()
        vc_uuid = "195c5fb6-68b5-4b6c-bbd6-76ee92fbde5e"
        vmware_uuid = ['vmware_service_instance_uuid:%s' % vc_uuid]
        vcenter_instance_uuid.return_value = vmware_uuid
        connector = {'platform': 'x86_64', 'os_type': 'linux',
                     'ip': '10.0.0.1',
                     'host': 'cinder-volume-backup-vmware-vc-a-0',
                     'multipath': False,
                     'initiator': 'iqn.1993-08.org.debian:01:c4f3207eed25',
                     "connection_capabilities": vmware_uuid}
        profile_id = mock.sentinel.profile_id
        get_storage_profile_id.return_value = profile_id
        ret = self._driver.initialize_connection(volume, connector)
        self.assertEqual(self._driver.STORAGE_TYPE, ret['driver_volume_type'])
        self.assertEqual(fcd_loc.fcd_id, ret['data']['id'])
        self.assertEqual(fcd_loc.ds_ref_val, ret['data']['ds_ref_val'])
        self.assertEqual(adapter_type, ret['data']['adapter_type'])

    def test_container_format(self):
        self._driver._validate_container_format('bare', mock.sentinel.image_id)

    def test_container_format_invalid(self):
        self.assertRaises(cinder_exceptions.ImageUnacceptable,
                          self._driver._validate_container_format,
                          'ova',
                          mock.sentinel.image_id)

    def _create_image_meta(self,
                           _id=IMAGE_ID,
                           name=IMAGE_NAME,
                           disk_format='vmdk',
                           size=1 * units.Gi,
                           container_format='bare',
                           vmware_disktype='streamOptimized',
                           vmware_adaptertype='lsiLogic',
                           is_public=True,
                           virtual_size=1 * units.Gi):
        return {'id': _id,
                'name': name,
                'disk_format': disk_format,
                'size': size,
                'container_format': container_format,
                'properties': {'vmware_disktype': vmware_disktype,
                               'vmware_adaptertype': vmware_adaptertype,
                               },
                'is_public': is_public,
                'virtual_size': virtual_size,
                }

    @mock.patch.object(FCD_DRIVER, '_get_adapter_type')
    @mock.patch('cinder.objects.Volume.update')
    @mock.patch('cinder.db.sqlalchemy.api.volume_update')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_ds_name_location')
    @mock.patch.object(VMDK_DRIVER,
                       '_create_volume_from_non_stream_optimized_image')
    @mock.patch.object(VMDK_DRIVER,
                       '_fetch_stream_optimized_image')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(datastore, 'DatastoreURL')
    @mock.patch.object(FCD_DRIVER, '_get_storage_profile_id')
    @ddt.data(vmdk.ImageDiskType.PREALLOCATED, vmdk.ImageDiskType.SPARSE,
              vmdk.ImageDiskType.STREAM_OPTIMIZED)
    def test_copy_image_to_volume(self,
                                  disk_type,
                                  get_storage_profile_id,
                                  datastore_url_cls,
                                  vops,
                                  create_disk_stream_opt_image,
                                  create_disk_non_stream_image,
                                  provider_loc_to_ds_name_loc,
                                  db_volume_update,
                                  volume_update,
                                  get_adapter_type):
        image_meta = self._create_image_meta(vmware_disktype=disk_type)
        image_service = mock.Mock()
        image_service.show.return_value = image_meta

        datastore = mock.Mock()
        datastore.value.return_value = "datastore-1"
        summary = mock.Mock(datastore=datastore)
        summary.name = 'ds1'
        vops.get_datastore.return_value = datastore
        adapter_type = mock.sentinel.adapter_type
        get_adapter_type.return_value = adapter_type

        vmdk_path = mock.Mock()
        vmdk_path.get_descriptor_ds_file_path.return_value = (
            "[ds1] cinder_vol/foo.vmdk")
        if disk_type == vmdk.ImageDiskType.PREALLOCATED:
            create_disk_non_stream_image.return_value = vmdk_path
        elif disk_type == vmdk.ImageDiskType.SPARSE:
            create_disk_non_stream_image.return_value = vmdk_path
        elif disk_type == vmdk.ImageDiskType.STREAM_OPTIMIZED:
            create_disk_stream_opt_image.return_value =\
                mock.sentinel.backing
        vops.get_vmdk_path.return_value = "[ds1] cinder_vol/foo.vmdk"

        dc_path = '/test-dc'
        vops.get_inventory_path.return_value = dc_path

        ds_url = mock.sentinel.ds_url
        datastore_url_cls.return_value = ds_url

        profile_id = mock.sentinel.profile_id
        get_storage_profile_id.return_value = profile_id

        fcd_loc = mock.Mock()
        provider_location = mock.sentinel.provider_location
        fcd_loc.provider_location.return_value = provider_location
        vops.register_disk.return_value = fcd_loc
        vops.get_backing_by_uuid.return_value = mock.sentinel.backing
        vops.get_disk_size.return_value = 2 * units.Gi
        vops.get_disk_device.return_value = {'backing': mock.sentinel.backing,
                                             'capacityInBytes': 2 * units.Gi,
                                             'unitNumber': 4}
        provider_loc_to_ds_name_loc.return_value = provider_location

        extra_specs = {
            'image_service:store_id': 'fake-store'
        }
        test_utils.create_volume_type(
            self._context.elevated(), id=fake.VOLUME_TYPE_ID,
            name="test_type", extra_specs=extra_specs)
        volume = self._create_volume_obj(volume_type_id=fake.VOLUME_TYPE_ID)
        image_id = self.IMAGE_ID
        self._driver.copy_image_to_volume(
            self._context, volume, image_service, image_id)

        if disk_type == vmdk.ImageDiskType.PREALLOCATED:
            create_disk_non_stream_image.assert_called_once_with(
                self._context, volume, image_service, image_id,
                image_meta['size'],
                volumeops.VirtualDiskAdapterType.LSI_LOGIC, disk_type)
        elif disk_type == vmdk.ImageDiskType.SPARSE:
            create_disk_non_stream_image.assert_called_once_with(
                self._context, volume, image_service, image_id,
                image_meta['size'],
                volumeops.VirtualDiskAdapterType.LSI_LOGIC, disk_type)
        elif disk_type == vmdk.ImageDiskType.STREAM_OPTIMIZED:
            create_disk_stream_opt_image.assert_called_once_with(
                self._context, volume, image_service, image_id,
                image_meta['size'],
                image_meta['properties']['vmware_adaptertype'])
        datastore_url_cls.assert_called_once_with(
            'https', self._driver.configuration.vmware_host_ip,
            'cinder_vol/foo.vmdk', '/test-dc', 'ds1')
        vops.register_disk.assert_called_once_with(
            str(ds_url),
            volume.name,
            datastore)
        vops.update_fcd_policy.assert_called_once_with(fcd_loc, profile_id,
                                                       key_id=None,
                                                       is_new=True)
        volume_update.assert_called_once_with(
            {'provider_location': provider_location}
        )

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(vim_util, 'get_moref')
    @mock.patch.object(FCD_DRIVER, '_create_backing')
    @mock.patch.object(image_transfer, 'upload_image')
    @mock.patch.object(VMDK_DRIVER, 'session')
    @mock.patch.object(FCD_DRIVER, '_delete_temp_backing')
    def test_copy_volume_to_image(
            self, delete_temp_backing, session, upload_image, create_backing,
            get_moref, vops, from_provider_loc, provider_loc_to_moref):
        fcd_loc = mock.Mock()
        ds_ref = mock.sentinel.ds_ref
        fcd_loc.ds_ref.return_value = ds_ref
        from_provider_loc.return_value = fcd_loc
        provider_loc_to_moref.return_value = None

        host_ref_val = mock.sentinel.host_ref_val
        vops.get_connected_hosts.return_value = [host_ref_val]

        host = mock.sentinel.host
        get_moref.return_value = host

        backing = mock.sentinel.backing
        create_backing.return_value = backing

        vmdk_file_path = mock.sentinel.vmdk_file_path
        vops.get_vmdk_path.return_value = vmdk_file_path
        vops.get_backing_by_uuid.return_value = backing

        extra_specs = {
            'image_service:store_id': 'fake-store'
        }
        test_utils.create_volume_type(
            self._context.elevated(), id=fake.VOLUME_TYPE_ID,
            name="test_type", extra_specs=extra_specs)
        volume = test_utils.create_volume(
            self._context, volume_type_id=fake.VOLUME_TYPE_ID,
            updated_at=self.updated_at)

        image_service = mock.sentinel.image_service
        image_meta = self._create_image_meta()
        self._driver.copy_volume_to_image(
            self._context, volume, image_service, image_meta)

        from_provider_loc.assert_called_once_with(volume.provider_location)
        create_backing.assert_called_once_with(
            volume, create_params={vmdk.CREATE_PARAM_DISK_LESS: True})
        vops.attach_fcd.assert_called_once_with(backing, fcd_loc)
        vops.get_vmdk_path.assert_called_once_with(backing)
        conf = self._driver.configuration
        upload_image.assert_called_once_with(
            self._context,
            conf.vmware_image_transfer_timeout_secs,
            image_service,
            image_meta['id'],
            volume.project_id,
            session=session,
            host=conf.vmware_host_ip,
            port=conf.vmware_host_port,
            vm=backing,
            vmdk_file_path=vmdk_file_path,
            vmdk_size=volume.size * units.Gi,
            image_name=image_meta['name'],
            store_id='fake-store',
            base_image_ref=None)
        vops.detach_fcd.assert_called_once_with(backing, fcd_loc)
        delete_temp_backing.assert_called_once_with(backing)

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_extend_volume(self, vops, from_provider_loc,
                           provider_loc_to_moref):
        fcd_loc = mock.sentinel.fcd_loc
        from_provider_loc.return_value = fcd_loc
        provider_loc_to_moref.return_value = fcd_loc

        volume = self._create_volume_obj()
        new_size = 3
        self._driver.extend_volume(volume, new_size)
        provider_loc_to_moref.assert_called_once_with(volume.provider_location)
        vops.extend_fcd.assert_called_once_with(
            fcd_loc, new_size * units.Ki)

    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_clone_fcd(self, vops, from_provider_loc):
        fcd_loc = mock.MagicMock()
        from_provider_loc.return_value = fcd_loc
        self._driver._session = mock.MagicMock()
        vops.get_fcd_consumer.return_value = None

        dest_fcd_loc = mock.sentinel.dest_fcd_loc
        vops.clone_fcd.return_value = dest_fcd_loc

        provider_loc = mock.sentinel.provider_loc
        name = mock.sentinel.name
        dest_ds_ref = mock.sentinel.dest_ds_ref
        disk_type = mock.sentinel.disk_type
        ret = self._driver._clone_fcd(provider_loc,
                                      name, dest_ds_ref, disk_type)
        self.assertEqual(dest_fcd_loc, ret)
        vops.clone_fcd.assert_called_once_with(
            name, fcd_loc, dest_ds_ref, disk_type,
            profile_id=None, key_id=None)

    @mock.patch.object(FCD_DRIVER, '_get_storage_profile_id')
    @mock.patch.object(FCD_DRIVER,
                       '_snap_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, '_clone_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    def _test_create_snapshot(
            self, from_provider_loc, vops, clone_fcd, select_ds_fcd,
            provider_loc_to_moref,
            provider_loc_to_ds_name_loc,
            snap_provider_loc_to_ds_name_loc,
            _get_storage_profile_id,
            use_fcd_snapshot=False, hidden_backend=None):
        self._driver._use_fcd_snapshot = use_fcd_snapshot

        provider_location = mock.sentinel.provider_location
        if use_fcd_snapshot:
            fcd_loc = mock.sentinel.fcd_loc
            from_provider_loc.return_value = fcd_loc

            fcd_snap_loc = mock.Mock()
            fcd_snap_loc.provider_location.return_value = mock.sentinel.fcd_loc
            vops.create_fcd_snapshot.return_value = fcd_snap_loc
            provider_loc_to_moref.return_value = fcd_snap_loc
            snap_provider_loc_to_ds_name_loc.return_value = provider_location

        else:
            ds_ref = mock.sentinel.ds_ref
            select_ds_fcd.return_value = ds_ref

            dest_fcd_loc = mock.Mock()
            dest_fcd_loc.provider_location.return_value = provider_location
            clone_fcd.return_value = dest_fcd_loc
            provider_loc_to_moref.return_value = None
            from_provider_loc.return_value = dest_fcd_loc
            provider_loc_to_ds_name_loc.return_value = provider_location
            _get_storage_profile_id.return_value = mock.sentinel.profile_id

        volume = self._create_volume_obj()
        snapshot = fake_snapshot.fake_snapshot_obj(
            self._context, volume=volume)
        if hidden_backend:
            snapshot.metadata = {
                snapshot_obj.SAP_HIDDEN_BACKEND_KEY: hidden_backend}
        ret = self._driver.create_snapshot(snapshot)
        self.assertEqual({'provider_location': provider_location}, ret)

        if use_fcd_snapshot:
            vops.create_fcd_snapshot.assert_called_once_with(
                fcd_loc, description="snapshot-%s" % snapshot.id)
        else:
            select_ds_fcd.assert_called_once_with(
                snapshot.volume,
                cinder_host=hidden_backend if hidden_backend and '#'
                in hidden_backend else None)
            clone_fcd.assert_called_once_with(
                volume.provider_location, snapshot, ds_ref,
                profile_id=mock.sentinel.profile_id, key_id=None)

    def test_create_snapshot_legacy(self):
        self._test_create_snapshot()

    def test_create_snapshot_legacy_hidden_pool(self):
        self._test_create_snapshot(
            hidden_backend='this-host@vmware_fcd#other_ds')

    def test_create_snapshot_legacy_hidden_backend_without_pool(self):
        # A backend-only value carries no datastore, so it must not be
        # forwarded as cinder_host.
        self._test_create_snapshot(hidden_backend='this-host@vmware_fcd')

    def test_create_snapshot(self):
        self._test_create_snapshot(use_fcd_snapshot=True)

    @mock.patch.object(FCD_DRIVER, '_snap_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_delete_fcd')
    @mock.patch.object(volumeops.FcdSnapshotLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def _test_delete_snapshot(
            self, vops, from_provider_loc, delete_fcd,
            provider_to_moref_loc, snap_provider_to_moref_loc,
            empty_provider_loc=False, use_fcd_snapshot=False):
        volume = self._create_volume_obj()
        snapshot = fake_snapshot.fake_snapshot_obj(
            self._context, volume=volume)

        if empty_provider_loc:
            snapshot.provider_location = None
        else:
            snapshot.provider_location = "test"
            if use_fcd_snapshot:
                snap_provider_to_moref_loc.return_value = mock.sentinel.fcd_loc
                fcd_snap_loc = mock.sentinel.fcd_snap_loc
                from_provider_loc.return_value = fcd_snap_loc
                provider_to_moref_loc.return_value = fcd_snap_loc
            else:
                snap_provider_to_moref_loc.return_value = None
                from_provider_loc.return_value = None
                provider_to_moref_loc.return_value = snapshot.provider_location

        self._driver.delete_snapshot(snapshot)
        if empty_provider_loc:
            delete_fcd.assert_not_called()
            vops.delete_fcd_snapshot.assert_not_called()
        elif use_fcd_snapshot:
            vops.delete_fcd_snapshot.assert_called_once_with(fcd_snap_loc)
        else:
            delete_fcd.assert_called_once_with(snapshot.provider_location)

    def test_delete_snapshot_legacy(self):
        self._test_delete_snapshot()

    def _fake_independent_snapshot(self, hidden_backend):
        volume = self._create_volume_obj()
        snapshot = fake_snapshot.fake_snapshot_obj(
            self._context, volume=volume)
        snapshot.provider_location = 'fake-fcd-id@fake-ds'
        snapshot.metadata = {
            snapshot_obj.SAP_HIDDEN_BACKEND_KEY: hidden_backend}
        self._driver.host = 'this-host@vmware_fcd'
        self._driver._admin_context = mock.sentinel.admin_context
        self._driver._remote_api = mock.Mock()
        return snapshot

    @mock.patch.object(FCD_DRIVER, '_snap_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_delete_fcd')
    def test_delete_snapshot_on_hidden_backend(self, delete_fcd,
                                               snap_provider_to_moref_loc):
        snap_provider_to_moref_loc.return_value = None
        hidden = 'other-host@vmware_fcd#pool'
        snapshot = self._fake_independent_snapshot(hidden)

        self._driver.delete_snapshot(snapshot)

        self._driver._remote_api.delete_fcd.assert_called_once_with(
            mock.sentinel.admin_context, hidden, 'fake-fcd-id@fake-ds')
        delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_snap_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_delete_fcd')
    def test_delete_snapshot_local_backend(self, delete_fcd,
                                           provider_to_moref_loc,
                                           snap_provider_to_moref_loc):
        snap_provider_to_moref_loc.return_value = None
        provider_to_moref_loc.return_value = mock.sentinel.provider_loc
        snapshot = self._fake_independent_snapshot(
            'this-host@vmware_fcd#other-pool')

        self._driver.delete_snapshot(snapshot)

        self._driver._remote_api.delete_fcd.assert_not_called()
        delete_fcd.assert_called_once_with(mock.sentinel.provider_loc)

    def test_delete_snapshot_with_empty_provider_loc(self):
        self._test_delete_snapshot(empty_provider_loc=True)

    def test_delete_snapshot(self):
        self._test_delete_snapshot(use_fcd_snapshot=True)

    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @ddt.data((1, 1), (1, 2))
    @ddt.unpack
    def test_extend_if_needed(self, cur_size, new_size, vops):
        fcd_loc = mock.sentinel.fcd_loc
        self._driver._extend_if_needed(fcd_loc, cur_size, new_size)
        if new_size > cur_size:
            vops.extend_fcd.assert_called_once_with(
                fcd_loc, new_size * units.Ki)
        else:
            vops.extend_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, '_get_disk_type')
    @mock.patch.object(FCD_DRIVER, '_get_storage_profile_id')
    @mock.patch.object(FCD_DRIVER, '_clone_fcd')
    @mock.patch.object(FCD_DRIVER, '_extend_if_needed')
    def test_create_volume_from_fcd(
            self, extend_if_needed, clone_fcd, get_storage_profile_id,
            get_disk_type, select_ds_fcd, provider_loc_to_moref_loc,
            provider_loc_to_ds_name_loc):
        ds_ref = mock.sentinel.ds_ref
        select_ds_fcd.return_value = ds_ref
        disk_type = mock.sentinel.disk_type
        get_disk_type.return_value = disk_type
        profile_id = mock.sentinel.profile_id
        get_storage_profile_id.return_value = profile_id
        cloned_fcd_loc = mock.Mock()
        dest_provider_loc = mock.sentinel.dest_provider_loc
        cloned_fcd_loc.provider_location.return_value = dest_provider_loc
        clone_fcd.return_value = cloned_fcd_loc
        provider_loc_to_moref_loc.return_value = mock.sentinel.provider_loc
        provider_loc = mock.sentinel.provider_loc
        provider_loc_to_ds_name_loc.return_value = dest_provider_loc
        cur_size = 1
        extra_specs = {'image_service:store_id': 'fake-store'}
        test_utils.create_volume_type(
            self._context.elevated(), id=fake.VOLUME_TYPE_ID,
            name="test_type", extra_specs=extra_specs)
        volume = self._create_volume_obj(volume_type_id=fake.VOLUME_TYPE_ID)
        ret = self._driver._create_volume_from_fcd(
            provider_loc, cur_size, volume)
        self.assertEqual({'provider_location': dest_provider_loc}, ret)
        select_ds_fcd.test_assert_called_once_with(volume)
        get_disk_type.test_assert_called_once_with(volume)
        clone_fcd.assert_called_once_with(provider_loc, volume,
                                          ds_ref, disk_type=disk_type,
                                          profile_id=profile_id,
                                          key_id=None)
        extend_if_needed.assert_called_once_with(
            cloned_fcd_loc, cur_size, volume.size)

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_snap_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_create_volume_from_fcd')
    @mock.patch.object(volumeops.FcdSnapshotLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, '_get_storage_profile_id')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, '_extend_if_needed')
    def _test_create_volume_from_snapshot(
            self, extend_if_needed, vops, get_storage_profile_id,
            from_provider_loc, create_volume_from_fcd,
            provider_to_moref, snap_provider_to_moref,
            provider_to_ds_name,
            use_fcd_snapshot=False):
        src_volume = self._create_volume_obj(vol_id=self.SRC_VOL_ID)
        snapshot = fake_snapshot.fake_snapshot_obj(
            self._context, volume=src_volume)
        volume = self._create_volume_obj(size=self.VOL_SIZE + 1)

        if use_fcd_snapshot:
            fcd_snap_loc = mock.MagicMock()
            from_provider_loc.return_value = fcd_snap_loc
            provider_to_moref.return_value = fcd_snap_loc

            profile_id = mock.sentinel.profile_id
            get_storage_profile_id.return_value = profile_id

            fcd_loc = mock.Mock()
            provider_loc = mock.sentinel.provider_loc
            fcd_loc.provider_location.return_value = provider_loc
            vops.create_fcd_from_snapshot.return_value = fcd_loc
            snap_provider_to_moref.return_value = provider_loc
            provider_to_ds_name.return_value = provider_loc
        else:
            from_provider_loc.return_value = None
            provider_to_moref.return_value = None
            snap_provider_to_moref.return_value = None

        ret = self._driver.create_volume_from_snapshot(volume, snapshot)
        if use_fcd_snapshot:
            self.assertEqual({'provider_location': provider_loc}, ret)
            vops.create_fcd_from_snapshot.assert_called_once_with(
                fcd_snap_loc, volume.name, volume.id, profile_id=profile_id,
                key_id=None)
            extend_if_needed.assert_called_once_with(
                fcd_loc, snapshot.volume_size, volume.size)
        else:
            create_volume_from_fcd.assert_called_once_with(
                snapshot.provider_location, snapshot.volume.size, volume)

    def test_create_volume_from_snapshot_legacy(self):
        self._test_create_volume_from_snapshot()

    def test_create_volume_from_snapshot(self):
        self._test_create_volume_from_snapshot(use_fcd_snapshot=True)

    @mock.patch.object(FCD_DRIVER, '_create_volume_from_fcd')
    def test_create_cloned_volume(self, create_volume_from_fcd):
        src_volume = self._create_volume_obj()
        volume = mock.sentinel.volume
        self._driver.create_cloned_volume(volume, src_volume)
        create_volume_from_fcd.assert_called_once_with(
            src_volume.provider_location, src_volume.size, volume)

    @mock.patch.object(FCD_DRIVER, '_provider_location_to_moref_location')
    @mock.patch.object(FCD_DRIVER, '_get_storage_profile')
    @mock.patch.object(FCD_DRIVER, '_get_extra_spec_storage_profile')
    @mock.patch.object(FCD_DRIVER, '_in_use')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(volumeops.FcdLocation, 'from_provider_location')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    @ddt.data({},
              {'storage_policy_enabled': False},
              {'same_profile': True},
              {'vol_in_use': True}
              )
    @ddt.unpack
    def test_retype(
            self, ds_sel, from_provider_location, vops, in_use,
            get_extra_spec_storage_profile, get_storage_profile,
            provider_location_to_moref_location,
            storage_policy_enabled=True, same_profile=False, vol_in_use=False):
        self._driver._storage_policy_enabled = storage_policy_enabled

        if storage_policy_enabled:
            profile = mock.sentinel.profile
            get_storage_profile.return_value = profile

            if same_profile:
                new_profile = profile
            else:
                new_profile = mock.sentinel.new_profile
            get_extra_spec_storage_profile.return_value = new_profile

            in_use.return_value = vol_in_use

            if not vol_in_use:
                fcd_loc = mock.sentinel.fcd_loc
                from_provider_location.return_value = fcd_loc
                provider_location_to_moref_location.return_value = fcd_loc

                new_profile_id = mock.Mock()
                ds_sel.get_profile_id.return_value = new_profile_id

        ctxt = mock.sentinel.ctxt
        volume = self._create_volume_obj()
        new_type = {'id': mock.sentinel.new_type_id}
        diff = mock.sentinel.diff
        host = mock.sentinel.host
        ret = self._driver.retype(ctxt, volume, new_type, diff, host)

        if not storage_policy_enabled:
            self.assertTrue(ret)
        else:
            get_storage_profile.assert_called_once_with(volume)
            get_extra_spec_storage_profile.assert_called_once_with(
                new_type['id'])
            if same_profile:
                self.assertTrue(ret)
            else:
                in_use.assert_called_once_with(volume)
                if vol_in_use:
                    self.assertFalse(ret)
                else:
                    ds_sel.get_profile_id.assert_called_once_with(new_profile)
                    vops.update_fcd_policy.assert_called_once_with(
                        fcd_loc, new_profile_id.uniqueId)

    def test_manage_existing_get_size(self):
        ref = {'source-name': '[ds1] vm-uuid/vm-uuid.vmdk', 'size_gb': 64}
        size = self._driver.manage_existing_get_size(
            mock.sentinel.volume, ref)
        self.assertEqual(64, size)

    def test_manage_existing_get_size_string_coercion(self):
        """size_gb as string is coerced to int."""
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': '128'}
        size = self._driver.manage_existing_get_size(
            mock.sentinel.volume, ref)
        self.assertEqual(128, size)

    def test_manage_existing_get_size_missing_size_gb(self):
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm-uuid/vm-uuid.vmdk'}
        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver.manage_existing_get_size,
            volume, ref)
        self.assertEqual('error', volume.status)

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    def test_manage_existing_get_size_invalid_size_gb(self, mock_log):
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm-uuid/vm-uuid.vmdk',
               'size_gb': 'not-an-int'}

        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver.manage_existing_get_size,
            volume, ref)

        self.assertEqual('error', volume.status)
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('not-an-int', warning_args)

    def test_parse_manage_existing_ref_valid(self):
        ref = {'source-name': '[eph_ds02] uuid/uuid.vmdk', 'size_gb': 64}
        ds_name, rel_path = self._driver._parse_manage_existing_ref(ref)
        self.assertEqual('eph_ds02', ds_name)
        self.assertEqual('uuid/uuid.vmdk', rel_path)

    def test_parse_manage_existing_ref_missing_source_name(self):
        ref = {'size_gb': 64}
        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver._parse_manage_existing_ref, ref)

    def test_parse_manage_existing_ref_invalid_format(self):
        ref = {'source-name': 'no-brackets-path.vmdk', 'size_gb': 64}
        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver._parse_manage_existing_ref, ref)

    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_same_datastore(
            self, ds_sel, vops, select_ds_fcd, prov_loc_to_name):
        """Same-datastore: no relocate, provider_location from source."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm-uuid/vm-uuid.vmdk', 'size_gb': 64}

        # Source datastore lookup
        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        # DC and inventory path
        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        # register_disk returns FcdLocation
        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-id-123'
        fcd_loc.ds_ref_val = 'datastore-101'
        fcd_loc.provider_location.return_value = (
            'fcd-id-123@datastore-101')
        vops.register_disk.return_value = fcd_loc

        # Target datastore is same as source
        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-101'
        select_ds_fcd.return_value = target_ds_ref

        prov_loc_to_name.return_value = 'fcd-id-123@ds1'

        result = self._driver.manage_existing(volume, ref)

        # Verify datastore lookup
        ds_sel.get_ds_ref_by_name.assert_called_once_with('ds1')
        vops.get_dc.assert_called_once_with(src_ds_ref)
        vops.get_inventory_path.assert_called_once_with(dc_ref)
        # Verify register_disk call with exact URL
        vops.register_disk.assert_called_once()
        reg_args = vops.register_disk.call_args
        self.assertIn('vm-uuid/vm-uuid.vmdk', reg_args[0][0])
        self.assertEqual(volume.name, reg_args[0][1])
        self.assertEqual(src_ds_ref, reg_args[0][2])
        # Same datastore: no relocate
        vops.relocate_fcd.assert_not_called()
        # provider_location converted from source fcd_loc
        prov_loc_to_name.assert_called_once_with(
            'fcd-id-123@datastore-101')
        self.assertEqual({'provider_location': 'fcd-id-123@ds1'}, result)

    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_different_datastore_relocates(
            self, ds_sel, vops, select_ds_fcd, prov_loc_to_name):
        """Cross-datastore: relocate called, provider_location uses target."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[src_ds] vm-uuid/vm-uuid.vmdk', 'size_gb': 64}

        # Source datastore
        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        # DC
        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        # register_disk
        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-123'
        fcd_loc.provider_location.return_value = 'fcd-123@datastore-101'
        vops.register_disk.return_value = fcd_loc

        # Target datastore is DIFFERENT
        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-202'
        select_ds_fcd.return_value = target_ds_ref

        prov_loc_to_name.return_value = 'fcd-123@nfs_target'

        result = self._driver.manage_existing(volume, ref)

        vops.relocate_fcd.assert_called_once_with(
            fcd_loc, target_ds_ref, volume.name)
        # provider_location must use TARGET moref, not source
        prov_loc_to_name.assert_called_once_with(
            'fcd-123@datastore-202')
        self.assertEqual({'provider_location': 'fcd-123@nfs_target'}, result)

    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_nfs_different_datastore_relocates(
            self, ds_sel, vops, select_ds_fcd, prov_loc_to_name):
        """NFS source on different datastore still triggers relocate."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[nfs_ds] vm-uuid/vm-uuid.vmdk', 'size_gb': 32}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-nfs-1'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-456'
        fcd_loc.provider_location.return_value = 'fcd-456@datastore-nfs-1'
        vops.register_disk.return_value = fcd_loc

        # Different target
        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-789'
        select_ds_fcd.return_value = target_ds_ref

        prov_loc_to_name.return_value = 'fcd-456@nfs_target'

        result = self._driver.manage_existing(volume, ref)

        vops.relocate_fcd.assert_called_once_with(
            fcd_loc, target_ds_ref, volume.name)
        # provider_location must use TARGET moref
        prov_loc_to_name.assert_called_once_with(
            'fcd-456@datastore-789')
        self.assertEqual({'provider_location': 'fcd-456@nfs_target'}, result)

    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_id_same_datastore_reuses_fcd(
            self, ds_sel, vops, select_ds_fcd, prov_loc_to_name):
        """source-id means the VMDK is already an FCD."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm-uuid/vm-uuid.vmdk',
               'source-id': 'existing-fcd-123',
               'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref
        vops.get_vmdk_path_for_fcd.return_value = (
            '[ds1] vm-uuid/vm-uuid.vmdk')

        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-101'
        select_ds_fcd.return_value = target_ds_ref

        prov_loc_to_name.return_value = 'existing-fcd-123@ds1'

        result = self._driver.manage_existing(volume, ref)

        vops.get_dc.assert_not_called()
        vops.get_inventory_path.assert_not_called()
        vops.register_disk.assert_not_called()
        vops.rename_fcd.assert_called_once()
        rename_args = vops.rename_fcd.call_args[0]
        self.assertEqual('existing-fcd-123', rename_args[0].fcd_id)
        self.assertEqual('datastore-101', rename_args[0].ds_ref_val)
        self.assertEqual(src_ds_ref, rename_args[1])
        self.assertEqual(volume.name, rename_args[2])
        vops.relocate_fcd.assert_not_called()
        prov_loc_to_name.assert_called_once_with(
            'existing-fcd-123@datastore-101')
        self.assertEqual({'provider_location': 'existing-fcd-123@ds1'},
                         result)

    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_id_different_datastore_relocates(
            self, ds_sel, vops, select_ds_fcd, prov_loc_to_name):
        """Existing FCDs are relocated like newly-registered FCDs."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm-uuid/vm-uuid.vmdk',
               'source-id': 'existing-fcd-456',
               'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref
        vops.get_vmdk_path_for_fcd.return_value = (
            '[ds1] vm-uuid/vm-uuid.vmdk')

        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-202'
        select_ds_fcd.return_value = target_ds_ref

        prov_loc_to_name.return_value = 'existing-fcd-456@nfs_target'

        result = self._driver.manage_existing(volume, ref)

        vops.register_disk.assert_not_called()
        vops.rename_fcd.assert_called_once()
        renamed_loc = vops.rename_fcd.call_args[0][0]
        self.assertEqual('existing-fcd-456', renamed_loc.fcd_id)
        self.assertEqual('datastore-101', renamed_loc.ds_ref_val)
        vops.relocate_fcd.assert_called_once()
        relocate_args = vops.relocate_fcd.call_args[0]
        self.assertEqual('existing-fcd-456', relocate_args[0].fcd_id)
        self.assertEqual('datastore-101', relocate_args[0].ds_ref_val)
        self.assertEqual(target_ds_ref, relocate_args[1])
        self.assertEqual(volume.name, relocate_args[2])
        prov_loc_to_name.assert_called_once_with(
            'existing-fcd-456@datastore-202')
        self.assertEqual({'provider_location': 'existing-fcd-456@nfs_target'},
                         result)

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_id_rename_failure_no_cleanup(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """rename_fcd failure must not register, relocate, or delete."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk',
               'source-id': 'existing-fcd-789',
               'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref
        vops.get_vmdk_path_for_fcd.return_value = '[ds1] vm/vm.vmdk'
        vops.rename_fcd.side_effect = vexc.VimException('rename failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        vops.register_disk.assert_not_called()
        vops.relocate_fcd.assert_not_called()
        vops.delete_fcd.assert_not_called()
        select_ds_fcd.assert_not_called()
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('existing-fcd-789', warning_args)
        self.assertIn('vm/vm.vmdk', warning_args)
        self.assertIn('rename failed', warning_args)

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_id_path_mismatch_no_cleanup(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """source-id must refer to the source-name VMDK."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk',
               'source-id': 'wrong-fcd-id',
               'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref
        vops.get_vmdk_path_for_fcd.return_value = '[ds1] other/other.vmdk'

        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        vops.rename_fcd.assert_not_called()
        vops.register_disk.assert_not_called()
        vops.relocate_fcd.assert_not_called()
        vops.delete_fcd.assert_not_called()
        select_ds_fcd.assert_not_called()
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('wrong-fcd-id', warning_args)
        self.assertIn('vm/vm.vmdk', warning_args)
        self.assertIn('other/other.vmdk', warning_args)

    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_register_failure_no_cleanup(
            self, ds_sel, vops, select_ds_fcd):
        """register_disk failure must not call delete_fcd or unregister."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        vops.register_disk.side_effect = vexc.VimException(
            'RegisterDisk failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        vops.delete_fcd.assert_not_called()
        select_ds_fcd.assert_not_called()

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_already_registered_requires_source_id(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """Already-registered VMDKs need source-id from Nova."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        vops.register_disk.side_effect = vexc.AlreadyExistsException(
            'Already exists')

        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        select_ds_fcd.assert_not_called()
        vops.delete_fcd.assert_not_called()
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('source-id', warning_args)
        self.assertIn('vm/vm.vmdk', warning_args)

    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_relocate_failure_preserves_fcd(
            self, ds_sel, vops, select_ds_fcd):
        """relocate_fcd failure must not delete the registered FCD."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.provider_location.return_value = 'fcd-123@datastore-101'
        fcd_loc.fcd_id = 'fcd-123'
        vops.register_disk.return_value = fcd_loc

        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-202'
        select_ds_fcd.return_value = target_ds_ref

        vops.relocate_fcd.side_effect = vexc.VimException('Relocate failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        vops.delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_ds_not_found_exception(
            self, ds_sel, vops, select_ds_fcd):
        """Backend exception from datastore lookup stays retryable."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[unknown_ds] vm/vm.vmdk', 'size_gb': 64}

        ds_sel.get_ds_ref_by_name.side_effect = vexc.VimException(
            'vCenter unavailable')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        vops.register_disk.assert_not_called()
        vops.delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_ds_returns_none(
            self, ds_sel, vops, select_ds_fcd):
        """get_ds_ref_by_name returning None raises InvalidReference."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[gone_ds] vm/vm.vmdk', 'size_gb': 64}

        ds_sel.get_ds_ref_by_name.return_value = None

        self.assertRaises(
            cinder_exceptions.ManageExistingInvalidReference,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        vops.register_disk.assert_not_called()
        vops.delete_fcd.assert_not_called()

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_source_url_failure_logs_warning(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """Failure before RegisterDisk logs and marks volume error."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref
        vops.get_dc.side_effect = vexc.VimException('dc lookup failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('vm/vm.vmdk', warning_args)
        self.assertIn('dc lookup failed', warning_args)
        vops.register_disk.assert_not_called()
        vops.delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_select_ds_failure_after_register(
            self, ds_sel, vops, select_ds_fcd):
        """_select_ds_fcd failure after register must not cleanup FCD."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-888'
        fcd_loc.provider_location.return_value = 'fcd-888@datastore-101'
        vops.register_disk.return_value = fcd_loc

        select_ds_fcd.side_effect = vexc.VimException(
            'No suitable datastore')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        vops.register_disk.assert_called_once()
        vops.delete_fcd.assert_not_called()
        vops.relocate_fcd.assert_not_called()

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch('cinder.volume.drivers.vmware.fcd.vim_util.get_moref_value')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_moref_compare_failure_logs_warning(
            self, ds_sel, vops, select_ds_fcd, get_moref_value, mock_log):
        """Moref comparison failure after register logs and keeps FCD."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-333'
        fcd_loc.provider_location.return_value = 'fcd-333@datastore-101'
        vops.register_disk.return_value = fcd_loc

        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-202'
        select_ds_fcd.return_value = target_ds_ref
        get_moref_value.side_effect = vexc.VimException('moref failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('error', volume.status)
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('fcd-333', warning_args)
        self.assertIn('moref failed', warning_args)
        vops.delete_fcd.assert_not_called()
        vops.relocate_fcd.assert_not_called()

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER,
                       '_provider_location_to_ds_name_location')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_post_relocate_provider_update_failure(
            self, ds_sel, vops, select_ds_fcd, prov_loc_to_name, mock_log):
        """Post-relocate provider update failure must log and preserve FCD."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-777'
        fcd_loc.provider_location.return_value = 'fcd-777@datastore-101'
        vops.register_disk.return_value = fcd_loc

        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-202'
        select_ds_fcd.return_value = target_ds_ref

        prov_loc_to_name.side_effect = vexc.VimException(
            'summary lookup failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        self.assertEqual('available', volume.status)
        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('fcd-777', warning_args)
        self.assertIn('datastore-202', warning_args)
        vops.delete_fcd.assert_not_called()

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_register_failure_logs_warning(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """Register failure logs warning with source path and reason."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        vops.register_disk.side_effect = vexc.VimException(
            'RegisterDisk failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('vm/vm.vmdk', warning_args)
        self.assertIn('ds1', warning_args)

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_relocate_failure_logs_warning(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """Relocate failure logs warning with FCD ID, target, and reason."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.provider_location.return_value = 'fcd-123@datastore-101'
        fcd_loc.fcd_id = 'fcd-123'
        vops.register_disk.return_value = fcd_loc

        target_ds_ref = mock.Mock()
        target_ds_ref.value = 'datastore-202'
        select_ds_fcd.return_value = target_ds_ref

        vops.relocate_fcd.side_effect = vexc.VimException('Relocate failed')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('fcd-123', warning_args)
        self.assertIn('datastore-202', warning_args)

    @mock.patch('cinder.volume.drivers.vmware.fcd.LOG')
    @mock.patch.object(FCD_DRIVER, '_select_ds_fcd')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    @mock.patch.object(FCD_DRIVER, 'ds_sel')
    def test_manage_existing_select_ds_failure_logs_warning(
            self, ds_sel, vops, select_ds_fcd, mock_log):
        """Target datastore selection failure logs warning with FCD ID."""
        volume = self._create_volume_obj()
        ref = {'source-name': '[ds1] vm/vm.vmdk', 'size_gb': 64}

        src_ds_ref = mock.Mock()
        src_ds_ref.value = 'datastore-101'
        ds_sel.get_ds_ref_by_name.return_value = src_ds_ref

        dc_ref = mock.Mock()
        vops.get_dc.return_value = dc_ref
        vops.get_inventory_path.return_value = '/dc1'

        fcd_loc = mock.Mock()
        fcd_loc.fcd_id = 'fcd-999'
        fcd_loc.provider_location.return_value = 'fcd-999@datastore-101'
        vops.register_disk.return_value = fcd_loc

        select_ds_fcd.side_effect = vexc.VimException(
            'No suitable datastore')

        self.assertRaises(
            vexc.VimException,
            self._driver.manage_existing, volume, ref)

        mock_log.warning.assert_called_once()
        warning_args = str(mock_log.warning.call_args)
        self.assertIn('fcd-999', warning_args)
        self.assertIn('vm/vm.vmdk', warning_args)

    def _setup_qtree_migration_mocks(self, vops, select_ds_for_volume):
        src_ds_info = mock.MagicMock()
        src_ds_info.type = 'NFS41'
        src_ds_info.__getitem__.side_effect = {'url': 'ds://src'}.__getitem__
        select_ds_for_volume.return_value = (None, None, None, src_ds_info)
        vops._get_mount_path.return_value = '10.0.0.1:/vol1/qtree_src'
        vops.get_netapp_for_ds.return_value = 'netapp.example.com'

        remote_api = mock.Mock()
        remote_api.select_ds_for_volume.return_value = {
            'datastore': 'datastore-202',
            'datastore_url': 'ds://tgt',
            'mount_path': '10.0.0.1:/vol1/qtree_tgt',
            'profile_id': 'prof-1',
        }
        remote_api.create_fcd.return_value = (
            'tgt-fcd@qtree_tgt', '[qtree_tgt] vol/tgt.vmdk')
        self._driver._remote_api = remote_api
        self._driver._remote_netapp_api = mock.Mock()
        return remote_api

    @mock.patch.object(FCD_DRIVER, '_register_kmip_key_id', return_value=None)
    @mock.patch.object(FCD_DRIVER, '_get_disk_type', return_value='thin')
    @mock.patch.object(FCD_DRIVER, '_select_ds_for_volume')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_migrate_unattached_qtree_failure_deletes_target_fcd(
            self, vops, select_ds_for_volume, get_disk_type, reg_kmip):
        volume = self._create_volume_obj()
        ctxt = mock.sentinel.context
        dest_host = 'host2@vmware_fcd#qtree_tgt'
        fcd_loc = mock.Mock()
        remote_api = self._setup_qtree_migration_mocks(
            vops, select_ds_for_volume)
        vops.migrate_unattached_qtree.side_effect = (
            cinder_exceptions.VolumeBackendAPIException(data='swap failed'))

        self.assertRaises(
            cinder_exceptions.VolumeBackendAPIException,
            self._driver._migrate_unattached,
            ctxt, dest_host, volume, fcd_loc, cross_vc=True)

        remote_api.delete_fcd.assert_called_once_with(
            ctxt, dest_host, 'tgt-fcd@qtree_tgt')
        vops.delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_register_kmip_key_id', return_value=None)
    @mock.patch.object(FCD_DRIVER, '_get_disk_type', return_value='thin')
    @mock.patch.object(FCD_DRIVER, '_select_ds_for_volume')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_migrate_unattached_qtree_timeout_preserves_target_fcd(
            self, vops, select_ds_for_volume, get_disk_type, reg_kmip):
        volume = self._create_volume_obj()
        ctxt = mock.sentinel.context
        dest_host = 'host2@vmware_fcd#qtree_tgt'
        fcd_loc = mock.Mock()
        remote_api = self._setup_qtree_migration_mocks(
            vops, select_ds_for_volume)
        vops.migrate_unattached_qtree.side_effect = (
            messaging.MessagingTimeout())

        self.assertRaises(
            messaging.MessagingTimeout,
            self._driver._migrate_unattached,
            ctxt, dest_host, volume, fcd_loc, cross_vc=True)

        remote_api.delete_fcd.assert_not_called()
        vops.delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_register_kmip_key_id', return_value=None)
    @mock.patch.object(FCD_DRIVER, '_get_disk_type', return_value='thin')
    @mock.patch.object(FCD_DRIVER, '_select_ds_for_volume')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_migrate_unattached_qtree_saves_before_deleting_source_fcd(
            self, vops, select_ds_for_volume, get_disk_type, reg_kmip):
        volume = mock.MagicMock()
        volume.id = self.VOL_ID
        volume.name = 'volume-%s' % self.VOL_ID
        volume.size = self.VOL_SIZE
        ctxt = mock.sentinel.context
        dest_host = 'host2@vmware_fcd#qtree_tgt'
        fcd_loc = mock.Mock()
        self._setup_qtree_migration_mocks(vops, select_ds_for_volume)
        call_order = []
        volume.save.side_effect = lambda: call_order.append('save')
        vops.delete_fcd.side_effect = (
            lambda loc: call_order.append('delete_fcd'))

        res = self._driver._migrate_unattached(
            ctxt, dest_host, volume, fcd_loc, cross_vc=True)

        self.assertEqual((True, None), res)
        volume.update.assert_called_once_with(
            {'provider_location': 'tgt-fcd@qtree_tgt'})
        self.assertEqual(['save', 'delete_fcd'], call_order)

    @mock.patch.object(FCD_DRIVER, '_register_kmip_key_id', return_value=None)
    @mock.patch.object(FCD_DRIVER, '_get_disk_type', return_value='thin')
    @mock.patch.object(FCD_DRIVER, '_select_ds_for_volume')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_migrate_unattached_qtree_swap_failure_preserves_target_fcd(
            self, vops, select_ds_for_volume, get_disk_type, reg_kmip):
        volume = self._create_volume_obj()
        ctxt = mock.sentinel.context
        dest_host = 'host2@vmware_fcd#qtree_tgt'
        fcd_loc = mock.Mock()
        remote_api = self._setup_qtree_migration_mocks(
            vops, select_ds_for_volume)
        exc = cinder_exceptions.VolumeBackendAPIException(data='swap failed')
        exc.qtree_swap_sent = True
        vops.migrate_unattached_qtree.side_effect = exc

        self.assertRaises(
            cinder_exceptions.VolumeBackendAPIException,
            self._driver._migrate_unattached,
            ctxt, dest_host, volume, fcd_loc, cross_vc=True)

        remote_api.delete_fcd.assert_not_called()
        vops.delete_fcd.assert_not_called()

    @mock.patch.object(FCD_DRIVER, '_register_kmip_key_id', return_value=None)
    @mock.patch.object(FCD_DRIVER, '_get_disk_type', return_value='thin')
    @mock.patch.object(FCD_DRIVER, '_select_ds_for_volume')
    @mock.patch.object(FCD_DRIVER, 'volumeops')
    def test_migrate_unattached_qtree_source_delete_failure_keeps_success(
            self, vops, select_ds_for_volume, get_disk_type, reg_kmip):
        volume = mock.MagicMock()
        volume.id = self.VOL_ID
        volume.name = 'volume-%s' % self.VOL_ID
        volume.size = self.VOL_SIZE
        ctxt = mock.sentinel.context
        dest_host = 'host2@vmware_fcd#qtree_tgt'
        fcd_loc = mock.Mock()
        self._setup_qtree_migration_mocks(vops, select_ds_for_volume)
        vops.delete_fcd.side_effect = vexc.VimConnectionException('gone')

        res = self._driver._migrate_unattached(
            ctxt, dest_host, volume, fcd_loc, cross_vc=True)

        self.assertEqual((True, None), res)
        volume.update.assert_called_once_with(
            {'provider_location': 'tgt-fcd@qtree_tgt'})
        volume.save.assert_called_once_with()
