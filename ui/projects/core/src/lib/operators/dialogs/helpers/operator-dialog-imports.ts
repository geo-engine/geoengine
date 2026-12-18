import {SymbologyCreatorComponent} from '../../../layers/symbology/symbology-creator/symbology-creator.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {LayerSelectionComponent} from './layer-selection/layer-selection.component';
import {MultiLayerSelectionComponent} from './multi-layer-selection/multi-layer-selection.component';
import {OperatorDialogContainerComponent} from './operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from './operator-output-name/operator-output-name.component';

/**
 * The building blocks of an operator dialog, for the `imports` of its component:
 * the panel header, the container with the create button, the input layer selection, the output name and the symbology.
 *
 * The template compiler keeps only the parts that a template uses, so importing the whole group costs nothing.
 * Don't add a part that loads on demand: it would end up in every chunk that imports the group.
 */
export const OPERATOR_DIALOG_IMPORTS = [
    PanelHeaderComponent,
    OperatorDialogContainerComponent,
    LayerSelectionComponent,
    MultiLayerSelectionComponent,
    OperatorOutputNameComponent,
    SymbologyCreatorComponent,
] as const;
