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
                    let (scene, ctl) = (self.clone(), ctl.clone());
                    let work = async move { scene.write_volume(disk, reservation, &ctl).await };
                    compio::runtime::spawn(work).detach();
                }
                Err(_) => self.check_refused(kind, &ctl),
            }
        }
    }

    async fn write_volume(&self, disk: usize, reservation: Reservation, ctl: &Ctl<RemoteMeta>) {
        let disk = &self.disks[disk];
        let Err(error) = self.synced.write_volume(reservation).await else { return };
        let ouroblob_shelf::Error::Io { source, .. } = &error else { panic!("{error}") };
        // If the node has given it up, it opens it anew before it uses it again
        if source.kind() != io::ErrorKind::StorageFull && disk.is_used(ctl) {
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
        assert!(!disk.bad.get(), "a volume goes to {}, which had an error", disk.dir);
        assert!(!disk.hangs(), "a volume goes to {}, which hangs", disk.dir);
        let has_room = shelf.free_bytes().expect("is known") >= GIB && !shelf.full();
        assert!(has_room, "a volume goes to {}, which is full", disk.dir);
        for other in ctl.shelves() {
            if let Some(other_disk) = self.fine_disk(kind, &other) {
                // One is the new one
                assert!(other.writing() >= shelf.writing() - 1, "{} has fewer volumes", other_disk.dir);
            }
        }
        sometimes!(self.away.get(), "wrote while the store was away");
        index
    }

    /// Checks that no disk could have taken a volume.
    fn check_refused(&self, kind: Disk, ctl: &Ctl<RemoteMeta>) {
        for shelf in ctl.shelves() {
            let disk = self.fine_disk(kind, &shelf);
            assert!(disk.is_none(), "{} should take a volume", disk.expect("is one").dir);
        }
    }

    /// Returns the disk of a shelf if it is of that kind and can take a volume, for
    /// all that is known.
    fn fine_disk(&self, kind: Disk, shelf: &Shelf) -> Option<&SceneDisk> {
        let disk = self.disks.iter().find(|disk| disk.shelf() == shelf.info().id)?;
        // Measuring writes too, and may have met an error that no writer saw
        let works = !disk.bad.get() && !shelf.failing();
        // Without power, no disk is fine
        let works = works && !compio_sim::fs::Disk::current().is_crashed();
        let fine = disk.is_quiet() && works && shelf.free_bytes().expect("is known") >= GIB;
        (disk.kind == kind && fine).then_some(disk)
    }
}
