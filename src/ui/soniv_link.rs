//! Settings › Connections › Soniv Link, and the dialog showing the pairing code.

use egui::Ui;

use super::{App, notes, pages, widgets};

/// Settings › Connections › Soniv Link.
pub(super) fn settings(app: &mut App, ui: &mut Ui) {
    let mut on = app.link_enabled;
    pages::settings_section(ui, crate::tr!("settings-link-title"), None, None, |ui| {
        pages::setting_row(ui, crate::tr!("settings-link"), Some(crate::tr!("settings-link-desc")), |ui| {
            if pages::toggle(ui, &mut on, crate::tr!("settings-link")).changed() {
                app.link_enabled = on;
                if !on {
                    app.soniv_link.stop();
                    app.dialog = None;
                }
            }
        });
        if !app.link_enabled {
            return;
        }
        pages::divider(ui);
        let mut pair = false;
        pages::setting_row(ui, crate::tr!("settings-link-pair"), Some(crate::tr!("settings-link-pair-desc")), |ui| {
            pair = widgets::pill(ui, crate::tr!("settings-link-show-code"), None, false).clicked();
        });
        if pair {
            app.soniv_link.new_code();
            app.dialog = Some(super::Dialog::PairSonivLink);
        }
        let peers = app.soniv_link.peers();
        for peer in &peers {
            ui.push_id(&peer.id, |ui| {
                pages::divider(ui);
                let here = if peer.connected {
                    crate::tr!("settings-link-here-now").to_owned()
                } else {
                    crate::soniv_link::last_seen_text(peer.last_seen)
                };
                let mut forget = false;
                pages::setting_row(ui, &peer.name, Some(&here), |ui| {
                    forget = widgets::pill(ui, crate::tr!("settings-link-forget"), None, false).clicked();
                });
                if forget {
                    app.soniv_link.forget(&peer.id);
                }
            });
        }
    });
}

/// The six digits shown here and on the other device while it pairs. False once it's closed
/// or the two-minute window has run out.
pub(super) fn pair_dialog(app: &mut App, ctx: &egui::Context) -> bool {
    use crate::soniv_link::CodeNow;
    use egui::vec2;
    let Some(code) = app.soniv_link.code() else { return false };
    let accent = app.accent_color();
    let id = egui::Id::unique("pair-soniv-link");
    widgets::modal_extras(ctx, id);
    let modal = egui::Modal::new(id).frame(notes::surface()).backdrop_color(crate::theme::shade(0.55)).show(ctx, |ui| {
        ui.set_width(440.0_f32.min(ctx.content_rect().width() - 48.0));
        egui::Frame::new().inner_margin(egui::Margin { left: 26, right: 26, top: 24, bottom: 22 }).show(ui, |ui| {
            ui.spacing_mut().item_spacing = vec2(0.0, 0.0);
            ui.label(egui::RichText::new(crate::tr!("dialog-pair-title")).font(crate::theme::bold(22.0)).color(crate::theme::text()));
            ui.add_space(18.0);
            ui.add(egui::Label::new(egui::RichText::new(crate::tr!("dialog-pair-body")).font(crate::theme::regular(14.0)).color(crate::theme::text_dim())).wrap());
            ui.add_space(18.0);
            // The same height with a code as without, so the card doesn't jump.
            let room = vec2(ui.available_width(), 88.0);
            ui.allocate_ui_with_layout(room, egui::Layout::top_down(egui::Align::Center), |ui| {
                ui.set_min_height(room.y);
                match &code {
                    CodeNow::Waiting { left } => {
                        ui.add_space(32.0);
                        ui.label(egui::RichText::new(crate::tr!("dialog-pair-waiting")).font(crate::theme::regular(14.0)).color(crate::theme::text()));
                        ui.add_space(8.0);
                        let left = super::fmt_time(left.as_secs_f32().ceil() as u32);
                        ui.label(egui::RichText::new(crate::tr!("dialog-pair-left", time = left.as_str())).font(crate::theme::regular(13.0)).color(crate::theme::text_dim()));
                    }
                    CodeNow::Good { digits, left } => {
                        let (a, b) = digits.split_at(digits.len() / 2);
                        ui.label(egui::RichText::new(format!("{a} {b}")).font(crate::theme::bold(44.0)).color(crate::theme::text()));
                        ui.add_space(8.0);
                        let left = super::fmt_time(left.as_secs_f32().ceil() as u32);
                        ui.label(egui::RichText::new(crate::tr!("dialog-pair-left", time = left.as_str())).font(crate::theme::regular(13.0)).color(crate::theme::text_dim()));
                    }
                    CodeNow::Out => {
                        ui.add_space(32.0);
                        ui.label(egui::RichText::new(crate::tr!("dialog-pair-out")).font(crate::theme::regular(14.0)).color(crate::theme::text()));
                    }
                }
            });
            ui.add_space(18.0);
            if code == CodeNow::Out {
                let (again, _, cancel) = super::dialogs::dialog_buttons(ui, crate::tr!("dialog-pair-new"), None, true, accent);
                return (again, cancel);
            }
            let row = vec2(ui.available_width(), 38.0);
            let cancel = ui.allocate_ui_with_layout(row, egui::Layout::right_to_left(egui::Align::Center), |ui| widgets::pill(ui, crate::tr!("ui-cancel"), None, false).clicked());
            (false, cancel.inner)
        }).inner
    });
    let (again, cancel) = modal.inner;
    if again {
        app.soniv_link.new_code();
    }
    ctx.request_repaint_after(std::time::Duration::from_millis(250));
    !cancel && !super::dialogs::dismissed(&modal)
}
