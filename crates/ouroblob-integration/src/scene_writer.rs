use std::io;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use compio_sim::sometimes;
use ouroblob_node::Ctl;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_types::Disk;

use crate::RemoteMeta;
use crate::Scene;
use crate::SceneDisk;
use crate::scene::GIB;

/// What writes on the node, and checks where it is sent.
impl Scene {
    /// Writes volumes, as many at a time as it takes.
    pub(crate) async fn write(self: Rc<Self>, ctl: Rc<Ctl<RemoteMeta>>) {
        loop {
            sleep(Duration::from_millis(below(8000))).await;
            let kind = if chance(0.5) { Disk::Ssd } else { Disk::Hdd };
            match ctl.reserve(kind) {
                Ok(reservation) => {
                    let disk = self.check_reserved(kind, &reservation, &ctl);
                    let scene = self.clone();
                    let work = async move { scene.write_volume(disk, reservation).await };
                    compio::runtime::spawn(work).detach();
                }
                Err(_) => self.check_refused(kind, &ctl),
            }
        }
    }

    async fn write_volume(&self, disk: usize, reservation: Reservation) {
        let disk = &self.disks[disk];
        let Err(error) = self.synced.write_volume(reservation).await else { return };
        let ouroblob_shelf::Error::Io { source, .. } = &error else { panic!("{error}") };
        if source.kind() != io::ErrorKind::StorageFull {
            disk.bad.set(true);
            disk.disturb(Duration::ZERO);
        }
    }

    /// Checks that a volume goes to a good disk, and returns which one it is.
    fn check_reserved(&self, kind: Disk, reservation: &Reservation, ctl: &Ctl<RemoteMeta>) -> usize {
        let shelf = reservation.shelf();
        let id = shelf.info().id;
        let index = self.disks.iter().position(|disk| disk.shelf() == id).expect("is one of them");
        let disk = &self.disks[index];
        assert_eq!(disk.kind, kind);
        assert!(!disk.has_failed(), "a volume goes to {}, which had an error", disk.dir());
        assert!(!disk.hangs(), "a volume goes to {}, which hangs", disk.dir());
        let load = shelf.load();
        let has_room = load.free_bytes >= GIB && !load.full;
        assert!(has_room, "a volume goes to {}, which is full", disk.dir());
        for other in ctl.shelves() {
            if let Some(other_disk) = self.fine_disk(kind, &other) {
                // Those with more free space get more, in proportion. One volume of this shelf is the new one
                let other = other.load();
                let share = (other.writing + 1) as f64 / other.free_bytes as f64;
                assert!(
                    share >= load.writing as f64 / load.free_bytes as f64,
                    "{} should get it",
                    other_disk.dir()
                );
            }
        }
        sometimes!(self.away.get(), "wrote while the store was away");
        index
    }

    /// Checks that no disk could have taken a volume.
    fn check_refused(&self, kind: Disk, ctl: &Ctl<RemoteMeta>) {
        for shelf in ctl.shelves() {
            let disk = self.fine_disk(kind, &shelf);
            assert!(disk.is_none(), "{} should take a volume", disk.expect("is one").dir());
        }
    }

    /// Returns the disk of a shelf if it is of that kind and can take a volume, for
    /// all that is known.
    fn fine_disk(&self, kind: Disk, shelf: &Shelf) -> Option<&SceneDisk> {
        let disk = self.disks.iter().find(|disk| disk.shelf() == shelf.info().id)?;
        // Without power, no disk is fine
        let works = !disk.has_failed() && !compio_sim::fs::Disk::current().is_crashed();
        let fine = disk.is_quiet() && works && shelf.load().free_bytes >= GIB;
        (disk.kind == kind && fine).then_some(disk)
    }
}
