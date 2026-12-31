use super::*;

const SIZE: u64 = 1000;

/// Returns shelves with that much used, each on a node of its own, in these zones.
fn shelves(used: &[u64], zones: &[&str]) -> BTreeMap<ShelfId, Level> {
    let level = |(index, used): (usize, &u64)| {
        let id = index as u64 + 1;
        let zone = zones.get(index).copied().unwrap_or_default().to_owned();
        (ShelfId::new(id), Level { node: NodeId::new(id), zone, used: *used, size: SIZE, is_open: true })
    };
    used.iter().enumerate().map(level).collect()
}

/// Returns units with volumes of 10 bytes on these shelves.
fn units(units: &[&[u64]]) -> Vec<Vec<(ShelfId, u64)>> {
    units.iter().map(|shelves| shelves.iter().map(|shelf| (ShelfId::new(*shelf), 10)).collect()).collect()
}

/// Returns the moves as numbers.
fn numbers(moves: Vec<Move>) -> Vec<(usize, Vec<(u64, u64)>)> {
    let places =
        |places: Vec<(ShelfId, ShelfId)>| places.into_iter().map(|(old, new)| (old.get(), new.get()));
    moves.into_iter().map(|(unit, moved)| (unit, places(moved).collect())).collect()
}

#[test]
fn test_nothing_moves_between_shelves_that_differ_by_little() {
    let volumes = units(&[&[1], &[1], &[2]]);
    assert_eq!(plan(shelves(&[600, 500], &[]), &volumes, 0.1), []);
    assert_eq!(numbers(plan(shelves(&[601, 500], &[]), &volumes, 0.1)), [(0, vec![(1, 2)])]);
    // One that is larger than the difference would only turn it around
    let large = vec![vec![(ShelfId::new(1), 300)]];
    assert_eq!(plan(shelves(&[500, 300], &[]), &large, 0.1), []);
}

#[test]
fn test_two_new_shelves_get_as_much_as_it_takes_and_nothing_moves_back() {
    let mut levels = shelves(&[600, 600, 600, 600, 0, 0], &[]);
    let mut volumes: Vec<Vec<_>> = (0..240).map(|index| vec![(ShelfId::new(index / 60 + 1), 10)]).collect();
    let mut rounds = 0;
    loop {
        let moves = plan(levels.clone(), &volumes, 0.1);
        if moves.is_empty() {
            break;
        }
        rounds += 1;
        for (unit, places) in moves {
            let (old, new) = places[0];
            assert!(old.get() <= 4 && new.get() >= 5, "unit {unit} goes from {old} to {new}");
            volumes[unit][0].0 = new;
            levels.entry(old).and_modify(|level| level.used -= 10);
            levels.entry(new).and_modify(|level| level.used += 10);
        }
    }
    let parts: Vec<_> = levels.values().map(Level::part).collect();
    let (least, most) = parts.iter().fold((1.0_f64, 0.0_f64), |(a, b), part| (a.min(*part), b.max(*part)));
    assert!(most - least <= 0.1 && least >= 0.3, "{parts:?}");
    assert!(rounds <= 2, "{rounds}");
}

#[test]
fn test_volumes_of_a_group_stay_on_different_nodes() {
    let mut levels = shelves(&[600, 590, 580, 100, 0], &[]);
    // The last two are on the same node
    levels.entry(ShelfId::new(5)).and_modify(|level| level.node = NodeId::new(4));
    let moves = numbers(plan(levels.clone(), &units(&[&[1, 2, 3]]), 0.1));
    assert_eq!(moves, [(0, vec![(1, 5)])]);
    // Only the one that is there already can go to the other disk of that node
    let moves = numbers(plan(levels, &units(&[&[1, 4]]), 0.05));
    assert_eq!(moves, [(0, vec![(4, 5)])]);
}

#[test]
fn test_no_volume_comes_to_a_zone_with_more_of_them() {
    let volumes = units(&[&[1, 2, 3]]);
    let zones = ["a", "b", "c", "b", "a"];
    // The emptiest is in zone b, which has one already
    let moves = numbers(plan(shelves(&[600, 100, 100, 0, 50], &zones), &volumes, 0.1));
    assert_eq!(moves, [(0, vec![(1, 5)])]);
    // Those that are in the same zone already may stay so
    let moves = numbers(plan(shelves(&[600, 600, 100, 0, 550], &["a", "a", "b", "a", "a"]), &volumes, 0.1));
    assert_eq!(moves, [(0, vec![(1, 4)])]);
}

#[test]
fn test_a_group_moves_of_which_most_volumes_get_to_better_places() {
    let levels = shelves(&[600, 600, 100, 100, 0, 0], &[]);
    let moves = numbers(plan(levels, &units(&[&[1, 3, 4], &[1, 2, 3]]), 0.1));
    assert_eq!(moves[0].0, 1, "{moves:?}");
    assert_eq!(moves[0].1.len(), 2, "{moves:?}");
}

#[test]
fn test_nothing_moves_to_a_disk_that_takes_no_data() {
    let mut levels = shelves(&[600, 300, 0], &[]);
    levels.entry(ShelfId::new(3)).and_modify(|level| level.is_open = false);
    assert_eq!(numbers(plan(levels.clone(), &units(&[&[1]]), 0.1)), [(0, vec![(1, 2)])]);
    levels.entry(ShelfId::new(2)).and_modify(|level| level.is_open = false);
    assert_eq!(plan(levels.clone(), &units(&[&[1]]), 0.1), []);
    // But a full one gets emptier
    levels.entry(ShelfId::new(1)).and_modify(|level| level.is_open = false);
    levels.entry(ShelfId::new(3)).and_modify(|level| level.is_open = true);
    assert_eq!(numbers(plan(levels, &units(&[&[1]]), 0.1)), [(0, vec![(1, 3)])]);
}
