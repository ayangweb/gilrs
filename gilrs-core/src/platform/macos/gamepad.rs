// Copyright 2016-2018 Mateusz Sieczko and other GilRs Developers
//
// Licensed under the Apache License, Version 2.0, <LICENSE-APACHE or
// http://apache.org/licenses/LICENSE-2.0> or the MIT license <LICENSE-MIT or
// http://opensource.org/licenses/MIT>, at your option. This file may not be
// copied, modified, or distributed except according to those terms.

use super::io_kit::*;
use super::FfDevice;
use crate::event_queue::{
    bounded, EnqueueResult, EventReceiver, EventSender, QueueItem, DEFAULT_EVENT_QUEUE_CAPACITY,
};
use crate::{AxisInfo, Event, EventType, PlatformError, PowerInfo, ResetError, ShutdownError};

use objc2_core_foundation::{kCFRunLoopDefaultMode, CFRetained, CFRunLoop, Type};
use objc2_io_kit::{
    kHIDPage_GenericDesktop, kHIDPage_VendorDefinedStart, kHIDUsage_GD_GamePad,
    kHIDUsage_GD_Joystick, kHIDUsage_GD_MultiAxisController, kIOHIDOptionsTypeNone,
    kIOReturnSuccess, IOHIDDevice, IOHIDElement, IOHIDElementType, IOHIDManager, IOHIDValue,
    IOReturn,
};
use uuid::Uuid;
use vec_map::VecMap;

use std::fmt::{Display, Formatter, Result as FmtResult};
use std::os::raw::c_void;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr::NonNull;
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerExit {
    Stopped,
    Panicked,
    Failed,
    TimedOut,
    StopSignalFailed,
}

#[derive(Debug)]
enum Control {
    Stop,
    Reset(SyncSender<Result<(), ResetError>>),
}

#[derive(Debug)]
pub struct Gilrs {
    gamepads: Vec<Gamepad>,
    device_infos: Arc<Mutex<Vec<DeviceInfo>>>,
    rx: EventReceiver<(Event, Option<Device>)>,
    control_tx: Option<SyncSender<Control>>,
    join_handle: Option<JoinHandle<()>>,
    completion: Option<Receiver<WorkerExit>>,
}

impl Gilrs {
    pub(crate) fn new() -> Result<Self, PlatformError> {
        let gamepads = Vec::new();
        let device_infos = Arc::new(Mutex::new(Vec::new()));

        let (tx, rx) = bounded(DEFAULT_EVENT_QUEUE_CAPACITY);
        let (control_tx, control_rx) = mpsc::sync_channel(1);
        let (join_handle, completion) = Self::spawn_thread(tx, device_infos.clone(), control_rx)?;

        Ok(Gilrs {
            gamepads,
            device_infos,
            rx,
            control_tx: Some(control_tx),
            join_handle: Some(join_handle),
            completion: Some(completion),
        })
    }

    fn spawn_thread(
        tx: EventSender<(Event, Option<Device>)>,
        device_infos: Arc<Mutex<Vec<DeviceInfo>>>,
        control_rx: Receiver<Control>,
    ) -> Result<(JoinHandle<()>, Receiver<WorkerExit>), PlatformError> {
        let (completion_tx, completion) = mpsc::sync_channel(1);
        let join_handle = thread::Builder::new()
            .name("gilrs".to_owned())
            .spawn(move || {
                let exit = match catch_unwind(AssertUnwindSafe(|| {
                    Self::run_iohid_thread(tx, device_infos, control_rx)
                })) {
                    Ok(Ok(())) => WorkerExit::Stopped,
                    Ok(Err(error)) => {
                        error!("macOS IOHID worker cleanup failed: {error:?}");
                        WorkerExit::Failed
                    }
                    Err(_) => {
                        error!("macOS IOHID worker panicked");
                        WorkerExit::Panicked
                    }
                };
                let _ = completion_tx.send(exit);
            })
            .map_err(|error| PlatformError::Other(Box::new(error)))?;

        Ok((join_handle, completion))
    }

    fn run_iohid_thread(
        tx: EventSender<(Event, Option<Device>)>,
        device_infos: Arc<Mutex<Vec<DeviceInfo>>>,
        control_rx: Receiver<Control>,
    ) -> Result<(), WorkerExit> {
        let manager = new_manager().ok_or(WorkerExit::Failed)?;
        let rl = CFRunLoop::current().ok_or(WorkerExit::Failed)?;

        // SAFETY: We pass the current thread's runloop, so the callback will
        // be run on this thread below.
        unsafe { manager.schedule_with_run_loop(&rl, kCFRunLoopDefaultMode.unwrap()) };

        // Keep one owned callback context alive for the entire IOHID run-loop
        // lifetime. The previous code registered pointers to temporary tuples.
        let context = Arc::new(Context {
            tx: tx.clone(),
            device_infos: device_infos.clone(),
        });
        // SAFETY: `context` is owned by this function and remains alive until
        // after the run loop has stopped and the manager has been closed.
        let context_ptr = Arc::as_ptr(&context) as *mut c_void;
        unsafe { manager.register_device_matching_callback(Some(device_matching_cb), context_ptr) };

        // SAFETY: Same as above.
        unsafe { manager.register_device_removal_callback(Some(device_removal_cb), context_ptr) };

        // SAFETY: Same as above.
        unsafe { manager.register_input_value_callback(Some(input_value_cb), context_ptr) };

        loop {
            match control_rx.try_recv() {
                Ok(Control::Stop) | Err(TryRecvError::Disconnected) => break,
                Ok(Control::Reset(ack)) => {
                    let epoch = tx.epoch();
                    let result = snapshot_devices(&manager, &device_infos, &tx, epoch)
                        .map_err(|_| ResetError::WorkerFailed);
                    let _ = ack.send(result);
                }
                Err(TryRecvError::Empty) => {}
            }
            // `CFRunLoopRunInMode` takes the mode as a raw `CFStringRef`, and a
            // null mode makes CoreFoundation log `invalid mode '(null)'` and
            // return immediately instead of waiting. Passing `None` here
            // therefore never blocked: this loop spun as fast as the CPU allowed
            // and an idle backend cost a full core. The default mode is the mode
            // the manager was scheduled on above, and it is a process-lifetime
            // constant.
            let default_mode = unsafe { kCFRunLoopDefaultMode };
            CFRunLoop::run_in_mode(default_mode, 0.1, false);
        }

        // SAFETY: There are no threading requirements from this.
        unsafe { manager.unschedule_from_run_loop(&rl, kCFRunLoopDefaultMode.unwrap()) };
        let close_result = manager.close(kIOHIDOptionsTypeNone);
        drop(context);
        if close_result != kIOReturnSuccess {
            return Err(WorkerExit::Failed);
        }
        Ok(())
    }

    pub(crate) fn next_event(&mut self) -> Option<Event> {
        self.rx
            .try_pop()
            .and_then(|item| self.handle_queue_item(item))
    }

    pub(crate) fn next_event_blocking(&mut self, timeout: Option<Duration>) -> Option<Event> {
        self.rx
            .pop_timeout(timeout)
            .and_then(|item| self.handle_queue_item(item))
    }

    fn handle_queue_item(&mut self, item: QueueItem<(Event, Option<Device>)>) -> Option<Event> {
        match item {
            QueueItem::Event(event) => self.handle_event(Some(event)),
            QueueItem::Overflow { dropped } => {
                if let Err(error) = self.reset() {
                    warn!("macOS recovery after queue overflow failed: {error:?}");
                }
                Some(Event::new(0, EventType::Overflow { dropped }))
            }
        }
    }

    fn handle_event(&mut self, event: Option<(Event, Option<Device>)>) -> Option<Event> {
        match event {
            Some((event, Some(device))) => {
                if event.event == EventType::Connected {
                    if self.gamepads.get(event.id).is_some() {
                        self.gamepads[event.id].is_connected = true;
                    } else {
                        match Gamepad::open(&device.0) {
                            Some(gamepad) => {
                                self.gamepads.push(gamepad);
                            }
                            None => {
                                error!("Failed to open gamepad: {:?}", event.id);
                                return None;
                            }
                        };
                    }
                }
                Some(event)
            }
            Some((event, None)) => {
                if event.event == EventType::Disconnected {
                    match self.gamepads.get_mut(event.id) {
                        Some(gamepad) => {
                            match self.device_infos.lock().unwrap().get_mut(event.id) {
                                Some(device_info) => device_info.is_connected = false,
                                None => {
                                    error!("Failed to find device_info: {:?}", event.id);
                                    return None;
                                }
                            };
                            gamepad.is_connected = false;
                        }
                        None => {
                            error!("Failed to find gamepad: {:?}", event.id);
                            return None;
                        }
                    }
                }
                Some(event)
            }
            None => None,
        }
    }

    pub fn gamepad(&self, id: usize) -> Option<&Gamepad> {
        self.gamepads.get(id)
    }

    /// Returns index greater than index of last connected gamepad.
    pub fn last_gamepad_hint(&self) -> usize {
        self.gamepads.len()
    }
    pub(crate) fn reset(&mut self) -> Result<(), ResetError> {
        self.rx.advance_epoch();
        let Some(control_tx) = self.control_tx.as_ref() else {
            return Err(ResetError::BackendUnavailable);
        };
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        control_tx
            .send(Control::Reset(ack_tx))
            .map_err(|_| ResetError::BackendUnavailable)?;
        match ack_rx.recv_timeout(SHUTDOWN_TIMEOUT) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(ResetError::TimedOut),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(ResetError::WorkerFailed),
        }
    }

    pub(crate) fn shutdown(&mut self) -> Result<(), ShutdownError> {
        self.stop_and_join().map_err(|error| match error {
            WorkerExit::Stopped | WorkerExit::Failed => ShutdownError::WorkerFailed,
            WorkerExit::Panicked => ShutdownError::WorkerPanicked,
            WorkerExit::TimedOut => ShutdownError::TimedOut,
            WorkerExit::StopSignalFailed => ShutdownError::StopSignalFailed,
        })
    }

    fn stop_and_join(&mut self) -> Result<(), WorkerExit> {
        let Some(join_handle) = self.join_handle.take() else {
            return Ok(());
        };

        let stop_result = self
            .control_tx
            .take()
            .map(|control_tx| control_tx.send(Control::Stop))
            .unwrap_or(Ok(()));
        let completion = self
            .completion
            .take()
            .map(|completion| completion.recv_timeout(SHUTDOWN_TIMEOUT));

        let result = match completion {
            Some(Ok(WorkerExit::Stopped)) => Ok(()),
            Some(Ok(WorkerExit::Failed)) => Err(WorkerExit::Failed),
            Some(Ok(WorkerExit::Panicked)) => Err(WorkerExit::Panicked),
            Some(Ok(WorkerExit::TimedOut | WorkerExit::StopSignalFailed)) => {
                Err(WorkerExit::StopSignalFailed)
            }
            Some(Err(mpsc::RecvTimeoutError::Timeout)) => Err(WorkerExit::TimedOut),
            Some(Err(mpsc::RecvTimeoutError::Disconnected)) => Err(WorkerExit::StopSignalFailed),
            None => Err(WorkerExit::StopSignalFailed),
        };

        if stop_result.is_err()
            && !matches!(result, Ok(()))
            && !matches!(result, Err(WorkerExit::Panicked) | Err(WorkerExit::Failed))
        {
            return Err(WorkerExit::StopSignalFailed);
        }

        if matches!(
            result,
            Ok(()) | Err(WorkerExit::Panicked) | Err(WorkerExit::Failed)
        ) {
            let deadline = Instant::now() + SHUTDOWN_TIMEOUT;
            while !join_handle.is_finished() {
                if Instant::now() >= deadline {
                    return Err(WorkerExit::TimedOut);
                }
                thread::sleep(Duration::from_millis(1));
            }
            return join_handle.join().map_err(|_| WorkerExit::Panicked);
        }

        Err(result.err().unwrap_or(WorkerExit::StopSignalFailed))
    }
}

impl Drop for Gilrs {
    fn drop(&mut self) {
        let dropped = self.rx.dropped_count();
        if dropped > 0 {
            warn!("macOS IOHID event queue dropped {dropped} events");
        }
        if self.join_handle.is_some() {
            if let Err(error) = self.stop_and_join() {
                error!("macOS IOHID worker shutdown was not clean: {error:?}");
            }
        }
    }
}

#[derive(Debug)]
#[allow(dead_code)]
pub struct Gamepad {
    name: String,
    vendor: Option<u16>,
    product: Option<u16>,
    uuid: Uuid,
    entry_id: u64,
    location_id: u32,
    page: u32,
    usage: u32,
    axes_info: VecMap<AxisInfo>,
    axes: Vec<EvCode>,
    hats: Vec<EvCode>,
    buttons: Vec<EvCode>,
    is_connected: bool,
}

impl Gamepad {
    fn open(device: &IOHIDDevice) -> Option<Gamepad> {
        let io_service = match IOService::new(device.service()) {
            Some(io_service) => io_service,
            None => {
                error!("Failed to get device service");
                return None;
            }
        };

        let entry_id = match io_service.get_registry_entry_id() {
            Some(entry_id) => entry_id,
            None => {
                error!("Failed to get entry id of device");
                return None;
            }
        };

        let location_id = match device.get_location_id() {
            Some(location_id) => location_id,
            None => {
                error!("Failed to get location id of device");
                return None;
            }
        };

        let page = match device.get_page() {
            Some(page) => {
                if page >= kHIDPage_VendorDefinedStart {
                    error!("Device HID page is Vendor Defined. {device:?}");
                    return None;
                }

                if page == kHIDPage_GenericDesktop {
                    page
                } else {
                    error!(
                        "Failed to get valid device. Expecting kHIDPage_GenericDesktop. Got \
                         0x{:X?}",
                        page
                    );
                    return None;
                }
            }
            None => {
                error!("Failed to get page of device");
                return None;
            }
        };

        let usage = match device.get_usage() {
            Some(usage) => {
                if usage == kHIDUsage_GD_GamePad
                    || usage == kHIDUsage_GD_Joystick
                    || usage == kHIDUsage_GD_MultiAxisController
                {
                    usage
                } else {
                    error!("Failed to get valid device: {:?}", usage);
                    return None;
                }
            }
            None => {
                error!("Failed to get usage of device");
                return None;
            }
        };

        let name = device.get_name().unwrap_or_else(|| {
            warn!("Failed to get name of device");
            "Unknown".into()
        });

        let uuid = Self::create_uuid(&device).unwrap_or_default();

        let mut gamepad = Gamepad {
            name,
            vendor: device.get_vendor_id(),
            product: device.get_product_id(),
            uuid,
            entry_id,
            location_id,
            page,
            usage,
            axes_info: VecMap::with_capacity(8),
            axes: Vec::with_capacity(8),
            hats: Vec::with_capacity(4),
            buttons: Vec::with_capacity(16),
            is_connected: true,
        };
        gamepad.collect_axes_and_buttons(&device_elements(&device));

        Some(gamepad)
    }

    fn create_uuid(device: &IOHIDDevice) -> Option<Uuid> {
        // SDL always uses USB bus for UUID
        let bustype = u32::to_be(0x03);

        let vendor_id = match device.get_vendor_id() {
            Some(vendor_id) => vendor_id.to_be(),
            None => {
                warn!("Failed to get vendor id of device");
                0
            }
        };

        let product_id = match device.get_product_id() {
            Some(product_id) => product_id.to_be(),
            None => {
                warn!("Failed to get product id of device");
                0
            }
        };

        let version = match device.get_version() {
            Some(version) => version.to_be(),
            None => {
                warn!("Failed to get version of device");
                0
            }
        };

        if vendor_id == 0 && product_id == 0 && version == 0 {
            None
        } else {
            Some(Uuid::from_fields(
                bustype,
                vendor_id,
                0,
                &[
                    (product_id >> 8) as u8,
                    product_id as u8,
                    0,
                    0,
                    (version >> 8) as u8,
                    version as u8,
                    0,
                    0,
                ],
            ))
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn vendor_id(&self) -> Option<u16> {
        self.vendor
    }

    pub fn product_id(&self) -> Option<u16> {
        self.product
    }

    pub fn uuid(&self) -> Uuid {
        self.uuid
    }

    pub fn power_info(&self) -> PowerInfo {
        PowerInfo::Unknown
    }

    pub fn is_ff_supported(&self) -> bool {
        false
    }

    /// Creates Ffdevice corresponding to this gamepad.
    pub fn ff_device(&self) -> Option<FfDevice> {
        Some(FfDevice)
    }

    pub fn buttons(&self) -> &[EvCode] {
        &self.buttons
    }

    pub fn axes(&self) -> &[EvCode] {
        &self.axes
    }

    pub(crate) fn axis_info(&self, nec: EvCode) -> Option<&AxisInfo> {
        self.axes_info.get(nec.usage as usize)
    }

    pub fn is_connected(&self) -> bool {
        self.is_connected
    }

    fn collect_axes_and_buttons(&mut self, elements: &Vec<CFRetained<IOHIDElement>>) {
        let mut cookies = Vec::new();

        self.collect_axes(elements, &mut cookies);
        self.axes.sort_by_key(|axis| axis.usage);
        self.hats.sort_by_key(|axis| axis.usage);
        // Because "hat is axis" is a gilrs thing, we want to ensure that all hats are at the end of
        // the axis vector, so the SDL mappings still work.
        self.axes.extend(&self.hats);

        self.collect_buttons(elements, &mut cookies);
        self.buttons.sort_by_key(|button| button.usage);
    }

    fn collect_axes(&mut self, elements: &Vec<CFRetained<IOHIDElement>>, cookies: &mut Vec<u32>) {
        for element in elements {
            let type_ = element.r#type();
            let cookie = element.cookie();
            let page = element.usage_page();
            let usage = element.usage();

            if element_is_collection(type_) {
                let children = element_children(element);
                self.collect_axes(&children, cookies);
            } else if element_is_axis(type_, page, usage) && !cookies.contains(&cookie) {
                cookies.push(cookie);
                self.axes_info.insert(
                    usage as usize,
                    AxisInfo {
                        min: element.logical_min() as _,
                        max: element.logical_max() as _,
                        deadzone: None,
                    },
                );
                self.axes.push(EvCode::new(page, usage));
            } else if element_is_hat(type_, page, usage) && !cookies.contains(&cookie) {
                cookies.push(cookie);
                self.axes_info.insert(
                    usage as usize,
                    AxisInfo {
                        min: -1,
                        max: 1,
                        deadzone: None,
                    },
                );
                self.hats.push(EvCode::new(page, usage));
                // All hat switches are translated into *two* axes
                self.axes_info.insert(
                    (usage + 1) as usize, // "+ 1" is assumed for usage of 2nd hat switch axis
                    AxisInfo {
                        min: -1,
                        max: 1,
                        deadzone: None,
                    },
                );
                self.hats.push(EvCode::new(page, usage + 1));
            }
        }
    }

    fn collect_buttons(
        &mut self,
        elements: &Vec<CFRetained<IOHIDElement>>,
        cookies: &mut Vec<u32>,
    ) {
        for element in elements {
            let type_ = element.r#type();
            let cookie = element.cookie();
            let page = element.usage_page();
            let usage = element.usage();

            if element_is_collection(type_) {
                let children = element_children(element);
                self.collect_buttons(&children, cookies);
            } else if element_is_button(type_, page, usage) && !cookies.contains(&cookie) {
                cookies.push(cookie);
                self.buttons.push(EvCode::new(page, usage));
            }
        }
    }
}

#[derive(Debug)]
struct DeviceInfo {
    entry_id: u64,
    location_id: u32,
    is_connected: bool,
}
#[cfg(feature = "serde-serialize")]
use serde::{Deserialize, Serialize};

#[cfg_attr(feature = "serde-serialize", derive(Serialize, Deserialize))]
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct EvCode {
    page: u32,
    usage: u32,
}

impl EvCode {
    fn new(page: u32, usage: u32) -> Self {
        EvCode { page, usage }
    }

    pub fn into_u32(self) -> u32 {
        (self.page << 16) | self.usage
    }
}

impl From<IOHIDElement> for crate::EvCode {
    fn from(e: IOHIDElement) -> Self {
        crate::EvCode(EvCode {
            page: e.usage_page(),
            usage: e.usage(),
        })
    }
}

impl Display for EvCode {
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        match self.page {
            PAGE_GENERIC_DESKTOP => f.write_str("GENERIC_DESKTOP")?,
            PAGE_BUTTON => f.write_str("BUTTON")?,
            page => f.write_fmt(format_args!("PAGE_{}", page))?,
        }
        f.write_fmt(format_args!("({})", self.usage))
    }
}

pub mod native_ev_codes {
    use super::*;

    pub const AXIS_LSTICKX: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_LSTICKX,
    };
    pub const AXIS_LSTICKY: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_LSTICKY,
    };
    pub const AXIS_LEFTZ: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_LEFTZ,
    };
    pub const AXIS_RSTICKX: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_RSTICKX,
    };
    pub const AXIS_RSTICKY: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_RSTICKY,
    };
    pub const AXIS_RIGHTZ: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_RIGHTZ,
    };
    pub const AXIS_DPADX: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_DPADX,
    };
    pub const AXIS_DPADY: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_DPADY,
    };
    pub const AXIS_RT: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_RT,
    };
    pub const AXIS_LT: EvCode = EvCode {
        page: super::PAGE_GENERIC_DESKTOP,
        usage: super::USAGE_AXIS_LT,
    };
    pub const AXIS_RT2: EvCode = EvCode {
        page: super::PAGE_SIMULATION,
        usage: super::USAGE_AXIS_RT2,
    };
    pub const AXIS_LT2: EvCode = EvCode {
        page: super::PAGE_SIMULATION,
        usage: super::USAGE_AXIS_LT2,
    };

    pub const BTN_SOUTH: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_SOUTH,
    };
    pub const BTN_EAST: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_EAST,
    };
    pub const BTN_C: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_C,
    };
    pub const BTN_NORTH: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_NORTH,
    };
    pub const BTN_WEST: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_WEST,
    };
    pub const BTN_Z: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_Z,
    };
    pub const BTN_LT: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_LT,
    };
    pub const BTN_RT: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_RT,
    };
    pub const BTN_LT2: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_LT2,
    };
    pub const BTN_RT2: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_RT2,
    };
    pub const BTN_SELECT: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_SELECT,
    };
    pub const BTN_START: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_START,
    };
    pub const BTN_MODE: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_MODE,
    };
    pub const BTN_LTHUMB: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_LTHUMB,
    };
    pub const BTN_RTHUMB: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_RTHUMB,
    };

    pub const BTN_DPAD_UP: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_DPAD_UP,
    };
    pub const BTN_DPAD_DOWN: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_DPAD_DOWN,
    };
    pub const BTN_DPAD_LEFT: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_DPAD_LEFT,
    };
    pub const BTN_DPAD_RIGHT: EvCode = EvCode {
        page: super::PAGE_BUTTON,
        usage: super::USAGE_BTN_DPAD_RIGHT,
    };
}

fn snapshot_devices(
    manager: &IOHIDManager,
    device_infos: &Arc<Mutex<Vec<DeviceInfo>>>,
    tx: &EventSender<(Event, Option<Device>)>,
    epoch: u64,
) -> Result<(), WorkerExit> {
    let Some(devices) = manager.devices() else {
        return Ok(());
    };
    let count = usize::try_from(devices.count()).map_err(|_| WorkerExit::Failed)?;
    let mut raw_devices = vec![std::ptr::null(); count];
    // SAFETY: CFSetGetValues fills the buffer with pointers owned by `devices`,
    // which remains alive for the duration of this function.
    unsafe { devices.values(raw_devices.as_mut_ptr()) };

    for raw_device in raw_devices {
        let Some(device) = (unsafe { raw_device.cast::<IOHIDDevice>().as_ref() }) else {
            continue;
        };
        let Some(service) = IOService::new(device.service()) else {
            continue;
        };
        let Some(entry_id) = service.get_registry_entry_id() else {
            continue;
        };
        let id = {
            let infos = device_infos.lock().unwrap();
            let Some(id) = infos
                .iter()
                .position(|info| info.entry_id == entry_id && info.is_connected)
            else {
                continue;
            };
            id
        };

        let mut cookies = Vec::new();
        let mut elements = Vec::new();
        collect_snapshot_elements(device_elements(device), &mut cookies, &mut elements);
        for element in elements {
            if let Some(value) = device_value(device, &element) {
                emit_value_event(id, &value, tx, epoch);
            }
        }
    }

    Ok(())
}

struct Context {
    tx: EventSender<(Event, Option<Device>)>,
    device_infos: Arc<Mutex<Vec<DeviceInfo>>>,
}

fn context_event_key(event: &Event) -> Option<u64> {
    match event.event {
        EventType::AxisValueChanged(_, code) => {
            Some(((event.id as u64) << 32) | code.into_u32() as u64)
        }
        _ => None,
    }
}

fn send_context_event(
    tx: &EventSender<(Event, Option<Device>)>,
    epoch: u64,
    event: Event,
    device: Option<Device>,
    latest: bool,
) {
    let result = match (latest, context_event_key(&event)) {
        (true, Some(key)) => tx.push_latest_with_epoch(epoch, key, (event, device)),
        _ => tx.push_with_epoch(epoch, (event, device)),
    };
    if matches!(result, EnqueueResult::Overflowed | EnqueueResult::Closed) {
        warn!("macOS IOHID event queue rejected an event: {result:?}");
    }
}

fn should_collect_snapshot_element(
    type_: IOHIDElementType,
    page: u32,
    usage: u32,
    cookie: u32,
    cookies: &mut Vec<u32>,
) -> bool {
    let supported_input = element_is_axis(type_, page, usage)
        || element_is_button(type_, page, usage)
        || element_is_hat(type_, page, usage);
    if !supported_input || cookies.contains(&cookie) {
        return false;
    }
    cookies.push(cookie);
    true
}

fn collect_snapshot_elements(
    elements: Vec<CFRetained<IOHIDElement>>,
    cookies: &mut Vec<u32>,
    output: &mut Vec<CFRetained<IOHIDElement>>,
) {
    for element in elements {
        let type_ = element.r#type();
        if element_is_collection(type_) {
            collect_snapshot_elements(element_children(&element), cookies, output);
        } else if should_collect_snapshot_element(
            type_,
            element.usage_page(),
            element.usage(),
            element.cookie(),
            cookies,
        ) {
            output.push(element);
        }
    }
}

fn emit_value_event(
    id: usize,
    value: &IOHIDValue,
    tx: &EventSender<(Event, Option<Device>)>,
    epoch: u64,
) {
    let element = value.element();
    let type_ = element.r#type();
    let page = element.usage_page();
    let usage = element.usage();

    if element_is_axis(type_, page, usage) {
        send_context_event(
            tx,
            epoch,
            Event::new(
                id,
                EventType::AxisValueChanged(
                    value.integer_value() as i32,
                    crate::EvCode(EvCode { page, usage }),
                ),
            ),
            None,
            true,
        );
    } else if element_is_button(type_, page, usage) {
        let event = if value.integer_value() == 0 {
            Event::new(
                id,
                EventType::ButtonReleased(crate::EvCode(EvCode { page, usage })),
            )
        } else {
            Event::new(
                id,
                EventType::ButtonPressed(crate::EvCode(EvCode { page, usage })),
            )
        };
        send_context_event(tx, epoch, event, None, false);
    } else if element_is_hat(type_, page, usage) {
        let range = element.logical_max() - element.logical_min() + 1;
        let shifted_value = value.integer_value() - element.logical_min();
        let dpad_value = match range {
            4 => shifted_value * 2,
            8 => shifted_value,
            _ => -1,
        };
        let x_axis_value = match dpad_value {
            5..=7 => -1,
            1..=3 => 1,
            _ => 0,
        };
        let y_axis_value = match dpad_value {
            3..=5 => 1,
            0 | 1 | 7 => -1,
            _ => 0,
        };
        send_context_event(
            tx,
            epoch,
            Event::new(
                id,
                EventType::AxisValueChanged(
                    x_axis_value,
                    crate::EvCode(EvCode {
                        page,
                        usage: USAGE_AXIS_DPADX,
                    }),
                ),
            ),
            None,
            true,
        );
        send_context_event(
            tx,
            epoch,
            Event::new(
                id,
                EventType::AxisValueChanged(
                    y_axis_value,
                    crate::EvCode(EvCode {
                        page,
                        usage: USAGE_AXIS_DPADY,
                    }),
                ),
            ),
            None,
            true,
        );
    }
}

extern "C-unwind" fn device_matching_cb(
    context: *mut c_void,
    _result: IOReturn,
    _sender: *mut c_void,
    device: NonNull<IOHIDDevice>,
) {
    // SAFETY: Validity of the pointer is upheld by the caller.
    let device = unsafe { device.as_ref() };
    // SAFETY: The context is the one we passed in `Gilrs::spawn_thread`.
    let context = unsafe { &*(context as *const Context) };
    let tx = &context.tx;
    let epoch = tx.epoch();
    let device_infos = &context.device_infos;

    let io_service = match IOService::new(device.service()) {
        Some(io_service) => io_service,
        None => {
            error!("Failed to get device service");
            return;
        }
    };

    let entry_id = match io_service.get_registry_entry_id() {
        Some(entry_id) => entry_id,
        None => {
            error!("Failed to get entry id of device");
            return;
        }
    };

    // Filter devices which will not succed in open(). If devices are added to the
    // DeviceInfo vec, it will cause a mismatch of IDs as they're derived from
    // the length of the DeviceInfo Vec, but devices which fail to open() will not
    // be pushed into the Gilrs inner gamepads vec, and panics will ensue.
    //
    // Try to open the device early, and if it fails, do not add it to device_infos
    match Gamepad::open(&device) {
        Some(gamepad) => drop(gamepad),
        None => {
            warn!("Failed to open device {device:?}. Skipping.");
            return;
        }
    }

    let mut device_infos = device_infos.lock().unwrap();
    let id = match device_infos
        .iter()
        .position(|info| info.entry_id == entry_id && info.is_connected)
    {
        Some(id) => {
            info!("Device is already registered: {:?}", entry_id);
            id
        }
        None => {
            let location_id = match device.get_location_id() {
                Some(location_id) => location_id,
                None => {
                    error!("Failed to get location id of device");
                    return;
                }
            };

            device_infos.push(DeviceInfo {
                entry_id,
                location_id,
                is_connected: true,
            });

            device_infos.len() - 1
        }
    };
    send_context_event(
        tx,
        epoch,
        Event::new(id, EventType::Connected),
        Some(Device(device.retain())),
        false,
    );
}

#[allow(clippy::type_complexity)]
unsafe extern "C-unwind" fn device_removal_cb(
    context: *mut c_void,
    _result: IOReturn,
    _sender: *mut c_void,
    device: NonNull<IOHIDDevice>,
) {
    // SAFETY: Validity of the pointer is upheld by the caller.
    let device = unsafe { device.as_ref() };
    // SAFETY: The context is the one we passed in `Gilrs::spawn_thread`.
    let context = unsafe { &*(context as *const Context) };
    let tx = &context.tx;
    let epoch = tx.epoch();
    let device_infos = &context.device_infos;

    let location_id = match device.get_location_id() {
        Some(location_id) => location_id,
        None => {
            error!("Failed to get location id of device");
            return;
        }
    };

    let device_infos = device_infos.lock().unwrap();
    let id = match device_infos
        .iter()
        .position(|info| info.location_id == location_id && info.is_connected)
    {
        Some(id) => id,
        None => {
            warn!("Failed to find device: {:?}", location_id);
            return;
        }
    };

    send_context_event(
        tx,
        epoch,
        Event::new(id, EventType::Disconnected),
        None,
        false,
    );
}

#[allow(clippy::type_complexity)]
unsafe extern "C-unwind" fn input_value_cb(
    context: *mut c_void,
    _result: IOReturn,
    sender: *mut c_void,
    value: NonNull<IOHIDValue>,
) {
    // SAFETY: Validity of the pointer is upheld by the caller.
    let value = unsafe { value.as_ref() };
    // SAFETY: The context is the one we passed in `Gilrs::spawn_thread`.
    let context = unsafe { &*(context as *const Context) };
    let tx = &context.tx;
    let epoch = tx.epoch();
    let device_infos = &context.device_infos;

    // SAFETY: TODO.
    let device = match unsafe { sender.cast::<IOHIDDevice>().as_ref() } {
        Some(device) => device,
        None => {
            error!("Failed to get device");
            return;
        }
    };

    let io_service = match device.get_service() {
        Some(io_service) => io_service,
        None => {
            error!("Failed to get device service");
            return;
        }
    };

    let entry_id = match io_service.get_registry_entry_id() {
        Some(entry_id) => entry_id,
        None => {
            error!("Failed to get entry id of device");
            return;
        }
    };

    let device_infos = device_infos.lock().unwrap();
    let id = match device_infos
        .iter()
        .position(|info| info.entry_id == entry_id && info.is_connected)
    {
        Some(id) => id,
        None => {
            warn!("Failed to find device: {:?}", entry_id);
            return;
        }
    };

    emit_value_event(id, value, tx, epoch);
}

#[cfg(test)]
mod tests {
    use super::*;
    use objc2_core_foundation::CFRunLoopRunResult;
    use objc2_io_kit::{kHIDPage_Button, kHIDUsage_Button_1, kHIDUsage_GD_X};
    use std::time::Instant;

    #[test]
    fn snapshot_filter_rejects_non_input_and_unsupported_elements() {
        let mut cookies = Vec::new();
        assert!(!should_collect_snapshot_element(
            IOHIDElementType::Feature,
            kHIDPage_GenericDesktop,
            kHIDUsage_GD_X,
            1,
            &mut cookies,
        ));
        assert!(!should_collect_snapshot_element(
            IOHIDElementType::Output,
            kHIDPage_Button,
            kHIDUsage_Button_1,
            2,
            &mut cookies,
        ));
        assert!(!should_collect_snapshot_element(
            IOHIDElementType::Collection,
            kHIDPage_GenericDesktop,
            kHIDUsage_GD_X,
            3,
            &mut cookies,
        ));
        assert!(!should_collect_snapshot_element(
            IOHIDElementType::Input_Misc,
            kHIDPage_VendorDefinedStart,
            1,
            4,
            &mut cookies,
        ));
        assert!(cookies.is_empty());
    }

    #[test]
    fn snapshot_filter_accepts_supported_inputs_and_deduplicates_cookies() {
        let mut cookies = Vec::new();
        assert!(should_collect_snapshot_element(
            IOHIDElementType::Input_Axis,
            kHIDPage_GenericDesktop,
            kHIDUsage_GD_X,
            10,
            &mut cookies,
        ));
        assert!(!should_collect_snapshot_element(
            IOHIDElementType::Input_Axis,
            kHIDPage_GenericDesktop,
            kHIDUsage_GD_X,
            10,
            &mut cookies,
        ));
        assert!(should_collect_snapshot_element(
            IOHIDElementType::Input_Button,
            kHIDPage_Button,
            kHIDUsage_Button_1,
            11,
            &mut cookies,
        ));
        assert!(should_collect_snapshot_element(
            IOHIDElementType::Input_Misc,
            kHIDPage_GenericDesktop,
            USAGE_AXIS_DPADX,
            12,
            &mut cookies,
        ));
        assert_eq!(cookies, vec![10, 11, 12]);
    }

    /// Process CPU time consumed so far, in seconds.
    fn process_cpu_seconds() -> f64 {
        // SAFETY: `getrusage` only writes the provided struct.
        unsafe {
            let mut usage: libc::rusage = std::mem::zeroed();
            if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
                return f64::NAN;
            }
            let to_seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1e6;
            to_seconds(usage.ru_utime) + to_seconds(usage.ru_stime)
        }
    }

    /// An idle backend must not consume a core.
    ///
    /// The worker loop used to poll the run loop with a null mode, which makes
    /// CoreFoundation return immediately instead of waiting, so the loop spun
    /// for as long as the backend existed and an idle gamepad backend cost a full
    /// core. This is the regression test for that: it creates a real backend with
    /// no gamepad attached and requires the idle CPU cost to stay low.
    #[test]
    fn idle_backend_does_not_spin() {
        // A host without a usable IOHID manager cannot run this backend at all.
        let Ok(gilrs) = Gilrs::new() else {
            eprintln!("skipping: IOHID backend unavailable on this host");
            return;
        };

        // Let device enumeration and start-up churn settle before measuring.
        thread::sleep(Duration::from_millis(250));

        let window = Duration::from_millis(1500);
        let cpu_before = process_cpu_seconds();
        let started = Instant::now();
        thread::sleep(window);
        let cpu_used = process_cpu_seconds() - cpu_before;
        let wall = started.elapsed().as_secs_f64();

        drop(gilrs);

        assert!(
            cpu_used.is_finite(),
            "could not read process CPU time on this host"
        );
        // A correct backend idles near zero. The threshold is loose because this
        // measures the whole process while other tests may share it, but it is far
        // below the full core a spinning worker used.
        let budget = wall * 0.35;
        assert!(
            cpu_used < budget,
            "idle backend used {cpu_used:.3}s CPU over {wall:.3}s wall, \
             above the {budget:.3}s idle budget: the worker is spinning"
        );
    }

    /// Pins the two properties the IOHID worker loop depends on.
    ///
    /// The loop used to call `CFRunLoop::run_in_mode(None, 0.1, false)`. A null
    /// mode makes CoreFoundation log `invalid mode '(null)'` and return
    /// immediately instead of waiting, so the loop never blocked: it spun as
    /// fast as the CPU allowed and an idle backend burned a full core. This test
    /// schedules a real manager, then requires the run loop to actually wait for
    /// the poll interval, which is what a correct mode buys, and confirms that a
    /// null mode does not.
    #[test]
    fn scheduled_run_loop_blocks_for_the_poll_interval() {
        // The poll interval the worker loop uses.
        const POLL: f64 = 0.1;

        let probe = thread::spawn(|| {
            let manager = new_manager().expect("iohid manager");
            let run_loop = CFRunLoop::current().expect("run loop");
            // SAFETY: the default mode is a process-lifetime CoreFoundation
            // constant, and this is the mode the manager is scheduled on.
            let mode = unsafe { kCFRunLoopDefaultMode };
            let mode_ref = mode.expect("default run loop mode");

            // SAFETY: `run_loop` is this thread's run loop and outlives the
            // schedule; the manager is unscheduled before it is dropped.
            unsafe { manager.schedule_with_run_loop(&run_loop, mode_ref) };

            let time = |mode: Option<&objc2_core_foundation::CFRunLoopMode>| {
                let started = Instant::now();
                let result = CFRunLoop::run_in_mode(mode, POLL, false);
                (started.elapsed(), result)
            };

            let (waited, result) = time(mode);
            // The regression itself: a null mode returns without waiting.
            let (null_waited, _) = time(None);

            // SAFETY: no threading requirements on this call.
            unsafe { manager.unschedule_from_run_loop(&run_loop, mode_ref) };
            (waited, result, null_waited)
        });

        let (waited, result, null_waited) = probe.join().expect("probe thread");

        assert!(
            waited >= Duration::from_millis(50),
            "run loop returned after {waited:?} instead of waiting ~{POLL}s, \
             so the worker loop would spin instead of block"
        );
        assert_ne!(
            result,
            CFRunLoopRunResult::Finished,
            "run loop reported that it has no sources, so polling it returns \
             immediately and the worker loop would spin"
        );
        assert!(
            null_waited < Duration::from_millis(50),
            "a null mode waited {null_waited:?} instead of returning immediately; \
             CoreFoundation no longer behaves as this fix assumes"
        );
    }
}
